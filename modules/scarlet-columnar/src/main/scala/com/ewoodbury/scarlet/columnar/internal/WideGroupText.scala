package com.ewoodbury.scarlet.columnar.internal

import java.util.Arrays

import scala.reflect.ClassTag

import com.ewoodbury.scarlet.columnar.internal.WideGroup.columnAt
import com.ewoodbury.scarlet.core.internal.Texts
import com.ewoodbury.scarlet.core.{BinaryBytes, ColumnField, ColumnKind}

/**
 * Groups on a string key, or on any key list that includes a string, binary, or uuid column.
 *
 * A string is interned once. Its hash is the contents, so two batches group together when their
 * dictionary codes differ, and one code that changes string across batches does not. The row loop
 * reads that id. A single string key records `dictCode -> groupId` for the batch and does not open
 * a group for a dictionary string no row uses. Binary and uuid compare by value. A null key
 * component folds into its own group, so `(NULL, 1)`, `(NULL, 2)`, and `(NULL, NULL)` are distinct
 * groups. An empty string and an empty binary are keys. Measure nulls follow [[WideGroup]]. Output
 * order is not a contract.
 *
 * Groups have dense ids in first-seen order, which is also the order they come out in. The keys of
 * one group lie side by side, so a row is compared with a group by reading one place.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object WideGroupText:

  /**
   * Keys of any supported kind, including binary and uuid: the columns [[WideGroup.laid]] writes.
   */
  private[columnar] def listed(
      batches: Seq[ColumnBatch],
      fields: Vector[ColumnField],
      keys: Vector[Int],
      ordinals: Vector[Int],
      sides: Vector[Measures],
      picks: Vector[(Int, Int)],
  ): ColumnBatch =
    val table = new ManyKeys(sides, keys.map(WideGroup.fieldKind(fields, _)))
    table.absorb(batches, keys, ordinals)
    table.emit(picks)

  /** The most code combinations [[ManyKeys.absorbSmall]] gives an entry each. */
  private val SmallCombinations = 4096L

  private[columnar] final class ManyKeys(sides: Vector[Measures], kinds: Vector[ColumnKind]):
    Measures.share(sides)
    private val width = kinds.size
    // A key takes the cells of a row from `at(k)` on: the id of a text or a binary, both halves of
    // a uuid, or the value. The first cells of a row have one bit for each key that is not null,
    // and the cells of a null key are zero, so two keys are equal when all their cells are.
    private val flags = (width + 63) >>> 6
    private val at = kinds.scanLeft(flags)((from, kind) => from + cellsOf(kind)).toArray
    private val stride = at(width)
    // One table for each string or binary key, whose ids are the cells.
    private val interns = Array.fill(width)(new DictIntern)
    private val binaries = Array.fill(width)(new BinaryIntern)

    // The cells of every group, one group after another in first-seen order.
    private var groupCap = 16
    private var cells = new Array[Long](groupCap * stride)
    private var size = 0
    // The hash of a group above its id plus one, or 0. A probe of another group, and growing the
    // table, then read nothing else.
    private var table = new Array[Long](32)

    // Room for one batch, kept from batch to batch: the cells of its rows, and their groups.
    private var rowCells = Array.emptyLongArray
    private var rowSlots = Array.emptyIntArray
    // Room for [[absorbSmall]].
    private var combined = Array.emptyIntArray
    private var founds = Array.emptyIntArray

    // For a single string key: the group plus one of each text id, the group of the null key, the
    // dictionary of the last batch, and the group of each code seen in it.
    private var textGroups = Array.emptyIntArray
    private var nullGroup = -1
    private var slotDictionary = Texts.empty
    private var dictionarySlots = Array.emptyIntArray

    def groups: Int = size

    def absorb(batches: Seq[ColumnBatch], keys: Vector[Int], ordinals: Vector[Int]): Unit =
      var left = batches.iterator.map(_.length.toLong).sum
      batches.foreach { batch =>
        val before = size
        val rows = batch.length
        if rowSlots.length < rows then rowSlots = new Array[Int](rows)
        keys match
          case Vector(key) if kinds.headOption.contains(ColumnKind.Utf8) => findDict(batch, key)
          case _ => if !findSmall(batch, keys) then findMixed(batch, keys)
        Measures.takeFound(sides, ordinals, batch, rowSlots)
        left -= rows
        // When nearly every row is a new group, the rows to come will be as well.
        if left > 0L && (size - before) * 8L >= rows * 7L then
          reserve(math.min(size + left, Int.MaxValue.toLong / (4L * stride)).toInt)
      }

    /**
     * Two or more string keys whose dictionaries are small. Every combination of codes has one
     * entry in `founds`, so a row hashes and compares its key only when it is the first of its
     * combination in the batch. False when a key is not a string or the combinations would not be
     * far fewer than the rows.
     */
    private def findSmall(batch: ColumnBatch, keys: Vector[Int]): Boolean =
      if !kinds.forall(_ == ColumnKind.Utf8) then false
      else
        val rows = batch.length
        val columns = keys.map(textColumn(batch, _)).toArray
        // One more value per key than its dictionary, for null.
        val combinations = columns.foldLeft(1L) { (total, column) =>
          if total > SmallCombinations then total
          else total * (column.texts.length.toLong + 1L)
        }
        if combinations > SmallCombinations || combinations * 4 > rows then false
        else
          if combined.length < rows then combined = new Array[Int](rows)
          else Arrays.fill(combined, 0, rows, 0)
          if founds.length < combinations then founds = new Array[Int](combinations.toInt)
          else Arrays.fill(founds, 0, combinations.toInt, 0)
          val ids = new Array[Array[Int]](width)
          var k = 0
          while k < width do
            combine(columns(k), rows, combined)
            ids(k) = interns(k).idsOf(columns(k))
            k += 1
          findCombined(columns, ids, rows)
          true

    /** Makes each row's combination in `into` one key longer. */
    private def combine(column: DictUtf8Column, rows: Int, into: Array[Int]): Unit =
      val words = column.validity.words
      val span = column.texts.length + 1
      if Validity.livePresent(words, rows) then combineCodes(column.codes, span, rows, into)
      else
        val codes = column.codes
        var row = 0
        while row < rows do
          val code = if Validity.isSet(words, row) then codes(row) + 1 else 0
          into(row) = into(row) * span + code
          row += 1

    private def combineCodes(codes: Array[Int], span: Int, rows: Int, into: Array[Int]): Unit =
      var row = 0
      while row < rows do
        into(row) = into(row) * span + codes(row) + 1
        row += 1

    private def findCombined(
        columns: Array[DictUtf8Column],
        ids: Array[Array[Int]],
        rows: Int,
    ): Unit =
      val (each, found, slots) = (combined, founds, rowSlots)
      var row = 0
      while row < rows do
        val known = found(each(row))
        if known != 0 then slots(row) = known - 1
        else
          val group = groupOfTexts(columns, ids, row)
          found(each(row)) = group + 1
          slots(row) = group
        row += 1

    private def groupOfTexts(
        columns: Array[DictUtf8Column],
        ids: Array[Array[Int]],
        row: Int,
    ): Int =
      if rowCells.length < stride then rowCells = new Array[Long](stride)
      val out = rowCells
      Arrays.fill(out, 0, stride, 0L)
      var k = 0
      while k < width do
        if columns(k).isValid(row) then
          out(k >>> 6) |= 1L << (k & 63)
          out(at(k)) = ids(k)(columns(k).codes(row)).toLong
        k += 1
      groupOf(out, 0, hashOf(out, 0))

    /**
     * One string key. Dictionary ids and hashes are computed once. Only codes on valid rows open a
     * group.
     */
    private def findDict(batch: ColumnBatch, key: Int): Unit =
      val column = textColumn(batch, key)
      val dictionary = column.texts
      // Group ids never change, so batches over one dictionary share what is found.
      if !(slotDictionary eq dictionary) then
        slotDictionary = dictionary
        dictionarySlots = new Array[Int](dictionary.length)
        Arrays.fill(dictionarySlots, -1)
      val (codeSlots, slots, codes) = (dictionarySlots, rowSlots, column.codes)
      val words = column.validity.words
      val hashes = column.hashesFor(column.length)
      var row = 0
      while row < column.length do
        slots(row) =
          if !Validity.isSet(words, row) then groupOfNull()
          else
            val code = codes(row)
            if codeSlots(code) < 0 then
              val hash = DictUtf8Column.hashAt(hashes, dictionary, code)
              codeSlots(code) = groupOfText(interns(0).idOf(dictionary, code, hash))
            codeSlots(code)
        row += 1

    private def groupOfText(id: Int): Int =
      if id >= textGroups.length then
        textGroups = Arrays.copyOf(textGroups, math.max(id + 1, math.max(16, id * 2)))
      if textGroups(id) == 0 then
        textGroups(id) = opened() + 1
        cells((size - 1) * stride) = 1L
        cells((size - 1) * stride + 1) = id.toLong
      textGroups(id) - 1

    /** The one group of null text keys, whose cells are all zero. */
    private def groupOfNull(): Int =
      if nullGroup < 0 then nullGroup = opened()
      nullGroup

    /** The next group, with room for its cells. */
    private def opened(): Int =
      if size == groupCap then reserve(size + 1)
      size += 1
      size - 1

    private def findMixed(batch: ColumnBatch, keys: Vector[Int]): Unit =
      val rows = batch.length
      val need = Math.multiplyExact(rows, stride)
      if rowCells.length < need then rowCells = new Array[Long](need)
      var k = 0
      while k < flags do
        clear(rowCells, k, rows)
        k += 1
      keys.lazyZip(kinds).lazyZip(kinds.indices).foreach((key, kind, k) => fill(batch, key, kind, k))
      findCells(rowCells, rows, rowSlots)

    private def clear(out: Array[Long], cell: Int, rows: Int): Unit =
      var to = cell
      while to < rows * stride do
        out(to) = 0L
        to += stride

    /** Writes key `k` of every row into its cells. */
    private def fill(batch: ColumnBatch, key: Int, kind: ColumnKind, k: Int): Unit =
      val rows = batch.length
      val column = columnAt(batch, key)
      val words = column.validity.words
      column match
        case c: DictUtf8Column => fillTexts(c, interns(k).idsOf(c), k)
        case c: Int32Column => fillInts(c.values, words, rows, k)
        case c: DateColumn => fillInts(c.values, words, rows, k)
        case c: Int64Column => fillLongs(c.values, words, rows, k, at(k))
        case c: TimestampColumn => fillLongs(c.values, words, rows, k, at(k))
        case c: TimeColumn => fillLongs(c.values, words, rows, k, at(k))
        case c: DecimalColumn => fillLongs(c.values, words, rows, k, at(k))
        case c: UuidColumn =>
          fillLongs(c.msbs, words, rows, k, at(k))
          fillLongs(c.lssbs, words, rows, k, at(k) + 1)
        case c: BinaryColumn => fillBinaries(c, k)
        case other =>
          throw new IllegalArgumentException(s"group key $kind is a ${other.logicalType} column")

    // One loop to a method. The first query to reach a loop inside a larger method waits for all
    // of that method to compile.
    private inline def fillWith(rows: Int, words: Array[Long], k: Int, cell: Int)(
        inline valueAt: Int => Long,
    ): Unit =
      val out = rowCells
      val flag = k >>> 6
      val bit = 1L << (k & 63)
      var row = 0
      var to = 0
      while row < rows do
        if Validity.isSet(words, row) then
          out(to + flag) |= bit
          out(to + cell) = valueAt(row)
        else out(to + cell) = 0L
        to += stride
        row += 1

    private def fillTexts(column: DictUtf8Column, ids: Array[Int], k: Int): Unit =
      val codes = column.codes
      fillWith(column.length, column.validity.words, k, at(k))(row => ids(codes(row)).toLong)

    private def fillInts(values: Array[Int], words: Array[Long], rows: Int, k: Int): Unit =
      fillWith(rows, words, k, at(k))(values(_).toLong)

    private def fillLongs(
        values: Array[Long],
        words: Array[Long],
        rows: Int,
        k: Int,
        cell: Int,
    ): Unit = fillWith(rows, words, k, cell)(values(_))

    private def fillBinaries(column: BinaryColumn, k: Int): Unit =
      val intern = binaries(k)
      fillWith(column.length, column.validity.words, k, at(k)) { row =>
        val (from, until) = (column.offsets(row), column.offsets(row + 1))
        intern.idOf(BinaryBytes.ofStored(Arrays.copyOfRange(column.bytes, from, until))).toLong
      }

    private def findCells(from: Array[Long], rows: Int, slots: Array[Int]): Unit =
      // Rows of one group often come one after another.
      var last = -1
      var lastHash = 0
      var row = 0
      var base = 0
      while row < rows do
        val hash = hashOf(from, base)
        if last < 0 || lastHash != hash || !same(last, from, base) then
          last = groupOf(from, base, hash)
          lastHash = hash
        slots(row) = last
        base += stride
        row += 1

    private def hashOf(from: Array[Long], base: Int): Int =
      var hash = 0L
      var cell = 0
      while cell < stride do
        hash = (hash ^ from(base + cell)) * 0x9e3779b97f4a7c15L
        hash ^= hash >>> 32
        cell += 1
      hash.toInt

    private def same(group: Int, from: Array[Long], base: Int): Boolean =
      val held = cells
      val start = group * stride
      var cell = 0
      while cell < stride && held(start + cell) == from(base + cell) do cell += 1
      cell == stride

    /** The group of the key in `from`, which is opened when it is not there. */
    private def groupOf(from: Array[Long], base: Int, hash: Int): Int =
      val mask = table.length - 1
      var index = hash & mask
      var entry = table(index)
      while entry != 0L && !(hashIn(entry) == hash && same(groupIn(entry), from, base)) do
        index = (index + 1) & mask
        entry = table(index)
      if entry != 0L then groupIn(entry)
      else
        val group = opened()
        System.arraycopy(from, base, cells, group * stride, stride)
        // Room for the group can have moved the table, and the group is not in it yet.
        if table.length - 1 != mask then index = free(table, hash)
        table(index) = entryOf(group, hash)
        group

    /** Room for `wanted` groups, at least doubling, in a table that stays under half full. */
    private def reserve(wanted: Int): Unit =
      if wanted > groupCap then
        val next = math.max(wanted, Math.multiplyExact(groupCap, 2))
        cells = Arrays.copyOf(cells, Math.multiplyExact(next, stride))
        sides.foreach(_.resizeTo(next))
        groupCap = next
        if textGroups.length == 0 && nullGroup < 0 then
          val grown = new Array[Long](Integer.highestOneBit(next) * 4)
          table.foreach { entry =>
            if entry != 0L then grown(free(grown, hashIn(entry))) = entry
          }
          table = grown

    private def free(in: Array[Long], hash: Int): Int =
      val mask = in.length - 1
      var index = hash & mask
      while in(index) != 0L do index = (index + 1) & mask
      index

    def emit(picks: Vector[(Int, Int)]): ColumnBatch =
      val keys = kinds.zipWithIndex.map { (kind, k) =>
        val present = presentOf(k)
        kind match
          case ColumnKind.Utf8 => textKeys(k, present)
          case ColumnKind.Binary =>
            val ids = cellOf(at(k))
            val values = Array.tabulate(size)(row => binaries(k)(ids(row).toInt))
            WideGroupPair.keyColumn(
              kind,
              Array.emptyLongArray,
              Array.empty[String],
              size,
              binaries = values,
              present = present,
            )
          case _ =>
            val seconds =
              if kind == ColumnKind.Uuid then cellOf(at(k) + 1) else Array.emptyLongArray
            WideGroupPair
              .keyColumn(
                kind,
                cellOf(at(k)),
                Array.empty[String],
                size,
                seconds,
                present = present,
              )
      }
      WideGroup.laidPrefix(keys, sides, size, picks)

    private def cellOf(cell: Int): Array[Long] =
      val out = new Array[Long](size)
      var group = 0
      while group < size do
        out(group) = cells(group * stride + cell)
        group += 1
      out

    private def presentOf(k: Int): Array[Boolean] =
      val out = new Array[Boolean](size)
      var group = 0
      while group < size do
        out(group) = (cells(group * stride + (k >>> 6)) & (1L << (k & 63))) != 0L
        group += 1
      out

    /** String key `k` of each group. Ids already are codes plus one, so no string is read. */
    private def textKeys(k: Int, present: Array[Boolean]): Column =
      val codes = new Array[Int](size)
      var group = 0
      while group < size do
        if present(group) then codes(group) = cells(group * stride + at(k)).toInt - 1
        group += 1
      interns(k).column(codes, Validity.packed(present), size)

  /** An id, from zero on, for each different binary. */
  @SuppressWarnings(
    Array(
      "org.wartremover.warts.MutableDataStructures",
    ),
  )
  private final class BinaryIntern:
    private val ids = scala.collection.mutable.HashMap.empty[BinaryBytes, Int]
    private val values = scala.collection.mutable.ArrayBuffer.empty[BinaryBytes]

    def apply(id: Int): BinaryBytes = if id < values.length then values(id) else BinaryBytes.empty

    def idOf(value: BinaryBytes): Int =
      ids.getOrElseUpdate(
        value, {
          values += value
          values.length - 1
        },
      )

  private def cellsOf(kind: ColumnKind): Int = if kind == ColumnKind.Uuid then 2 else 1

  private def entryOf(group: Int, hash: Int): Long = (hash.toLong << 32) | (group + 1).toLong

  private def groupIn(entry: Long): Int = entry.toInt - 1

  private def hashIn(entry: Long): Int = (entry >>> 32).toInt

  private[columnar] def textColumn(batch: ColumnBatch, ordinal: Int): DictUtf8Column =
    columnAt(batch, ordinal) match
      case column: DictUtf8Column => column
      case other =>
        throw new IllegalStateException(s"column $ordinal is ${other.logicalType}, expected Utf8")
