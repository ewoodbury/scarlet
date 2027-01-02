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
 * Groups have dense ids in first-seen order. Key arrays, hashes and measure accumulators are
 * indexed by group id and are append-only; only the probing `table` (group id + 1, 0 empty) moves
 * on growth, reinserted in old table order so the emitted slot order is unchanged.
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
      spread: Option[SpreadSides] = None,
  ): ColumnBatch =
    val table = new ManyKeys(sides, keys.map(WideGroup.fieldKind(fields, _)), spread)
    table.absorb(batches, keys, ordinals)
    table.emit(picks)

  /**
   * The keys of a batch, a column at a time. `values` has the number or the id of the string, and
   * zero for a null. `nulls` has `marks` words for each row, with a bit for each key that is null.
   */
  private final class BatchKeys(width: Int, marks: Int, rows: Int):
    val values: Array[Array[Long]] = new Array[Array[Long]](width)
    val seconds: Array[Array[Long]] = new Array[Array[Long]](width)
    val binaries: Array[Array[BinaryBytes]] = new Array[Array[BinaryBytes]](width)
    val nulls: Array[Long] = new Array[Long](rows * marks)

  /** The most code combinations [[ManyKeys.absorbSmall]] gives an entry each. */
  private val SmallCombinations = 4096L

  /**
   * 13k wraps at k = 3 (rotations are mod 32), so a fourth key on spreads by an odd multiply; keys
   * 0..2 keep the two-key and one-key hashes.
   */
  private inline def scattered(hash: Int, k: Int): Int =
    if k <= 2 then hash else hash * (0x9e3779b1 + 2 * k)

  private[columnar] final class ManyKeys(
      sides: Vector[Measures],
      kinds: Vector[ColumnKind],
      spread: Option[SpreadSides] = None,
  ):
    // Room for [[absorbSmall]], kept from batch to batch.
    private var combined = Array.emptyIntArray
    private var founds = Array.emptyIntArray

    private val rowSlots = new WideGroup.RowSlots(sides, spread)
    private val width = kinds.size
    private val text = kinds.map(_ == ColumnKind.Utf8).toArray
    // One table for each string key. Its strings are the dictionary of the key column that comes
    // out, and `held` has each group's id in it.
    private val interns = Array.fill(width)(new DictIntern)
    private val binary = kinds.map(_ == ColumnKind.Binary).toArray
    private val uuid = kinds.map(_ == ColumnKind.Uuid).toArray
    private var nullTextSlot = -1
    private var cap = 32
    private var groupCap = 16
    // The hash of a group in the high half and its number plus one in the low half. A row that
    // looks for its group reads no other array until the whole hash is the same.
    private var table = new Array[Long](cap)
    // The words of one group, one after the other: its keys, and then which of them are null. A
    // row compares its whole key with one or two cache lines, and not with one for each column.
    private val marks = (width + 63) >> 6
    private val stride = width + marks
    private var held = new Array[Long](groupCap * stride)
    private val wide = binary.exists(identity) || uuid.exists(identity)
    private var seconds = Array.tabulate(width)(k =>
      if uuid(k) then new Array[Long](groupCap) else Array.emptyLongArray,
    )
    private var bins = Array.tabulate(width)(k =>
      if binary(k) then new Array[BinaryBytes](groupCap) else Array.empty[BinaryBytes],
    )
    private var size = 0
    // The dictionary of the last single string key, and the group of each code seen in it.
    private var slotDictionary = Texts.empty
    private var dictionarySlots = Array.emptyIntArray

    def groups: Int = size

    /** About what the table takes, without the strings of its keys: they are in the input. */
    def bytes: Long =
      val more = binary.count(identity) * 4L + uuid.count(identity) * 8L
      val group = stride * 8L + more + sides.map(_.groupBytes).sum
      groupCap * group + cap * 8L

    /** Hashes a batch one key column at a time. */
    def absorb(batches: Seq[ColumnBatch], keys: Vector[Int], ordinals: Vector[Int]): Unit =
      keys match
        case Vector(key) if text(0) =>
          batches.foreach(batch => absorbDict(batch, key, ordinals))
        case _ =>
          batches.foreach { batch =>
            if !absorbSmall(batch, keys, ordinals) then absorbMixed(batch, keys, ordinals)
          }

    /**
     * Two or more string keys whose dictionaries are small. Every combination of codes has one
     * entry in `found`, so a row hashes and compares its key only when it is the first of its
     * combination in the batch. False when a key is not a string or the combinations would not be
     * far fewer than the rows.
     */
    private def absorbSmall(
        batch: ColumnBatch,
        keys: Vector[Int],
        ordinals: Vector[Int],
    ): Boolean =
      if !text.forall(identity) then false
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
          val at = combined
          if founds.length < combinations then founds = new Array[Int](combinations.toInt)
          else Arrays.fill(founds, 0, combinations.toInt, 0)
          val ids = Array.tabulate(width)(k => interns(k).idsOf(columns(k)))
          columns.foreach(combine(_, rows, at))
          feedSmall(batch, ordinals, new OneRow(columns, ids), at, founds)
          true

    /** A batch of string keys, of which only a few rows are read. */
    private final class OneRow(columns: Array[DictUtf8Column], ids: Array[Array[Int]]):
      private val read = new BatchKeys(width, marks, 1)
      private var k = 0
      while k < width do
        read.values(k) = new Array[Long](1)
        k += 1

      def slotOf(row: Int): Int =
        Arrays.fill(read.nulls, 0L)
        var hash = 0
        var k = 0
        while k < width do
          val column = columns(k)
          val valid = Validity.isSet(column.validity.words, row)
          val id = if valid then ids(k)(column.codes(row)) else 0
          if !valid then read.nulls(k >> 6) |= 1L << k
          read.values(k)(0) = id.toLong
          val one = if valid then interns(k).hashOf(id) else ColumnHash.mixLong(0L)
          hash ^= Integer.rotateLeft(scattered(one, k), 13 * k)
          k += 1
        slotOfMixed(read, 0, hash)

    /** Makes each row's combination in `at` one key longer. */
    private def combine(column: DictUtf8Column, rows: Int, at: Array[Int]): Unit =
      val words = column.validity.words
      val span = column.texts.length + 1
      if Validity.livePresent(words, rows) then combineCodes(column.codes, span, rows, at)
      else
        val codes = column.codes
        var row = 0
        while row < rows do
          val code = if Validity.isSet(words, row) then codes(row) + 1 else 0
          at(row) = at(row) * span + code
          row += 1

    private def combineCodes(codes: Array[Int], span: Int, rows: Int, at: Array[Int]): Unit =
      var row = 0
      while row < rows do
        at(row) = at(row) * span + codes(row) + 1
        row += 1

    private def feedSmall(
        batch: ColumnBatch,
        ordinals: Vector[Int],
        keys: OneRow,
        at: Array[Int],
        found: Array[Int],
    ): Unit =
      rowSlots.feed(batch, ordinals) { row =>
        val known = found(at(row))
        if known != 0 then known - 1 else openSmall(keys, row, at(row), found)
      }

    /** The slot of the first row of its combination in the batch. */
    private def openSmall(keys: OneRow, row: Int, at: Int, found: Array[Int]): Int =
      val slot = keys.slotOf(row)
      found(at) = slot + 1
      slot

    /**
     * One string key. Dictionary ids and hashes are computed once. Only codes on valid rows open a
     * group. After that, the measure loop reads `codeSlot(codes(row))`.
     */
    private def absorbDict(batch: ColumnBatch, key: Int, ordinals: Vector[Int]): Unit =
      val column = textColumn(batch, key)
      val dictionary = column.texts
      val codes = column.codes
      val words = column.validity.words
      val rows = column.length
      // Group ids never change, so batches over one dictionary share what is found.
      if !(slotDictionary eq dictionary) then
        slotDictionary = dictionary
        dictionarySlots = new Array[Int](dictionary.length)
        Arrays.fill(dictionarySlots, -1)
      val codeSlot = dictionarySlots
      val intern = interns(0)
      val textHashes = column.hashesFor(rows)
      var row = 0
      while row < rows do
        if Validity.isSet(words, row) then
          val code = codes(row)
          if codeSlot(code) < 0 then
            val id = intern.idOf(
              dictionary,
              code,
              DictUtf8Column.hashAt(textHashes, dictionary, code),
            )
            codeSlot(code) = slotOfId(id, intern.hashOf(id))
        row += 1
      rowSlots.feed(batch, ordinals) { row =>
        if Validity.isSet(words, row) then codeSlot(codes(row)) else nullTextSlotOf()
      }

    /** The one group id for null text keys, allocated on first use. */
    private def nullTextSlotOf(): Int =
      if (nullTextSlot >= 0) then nullTextSlot
      else
        val gid = newGroup(freeEntry(0), 0)
        held(gid * stride + width) = 1L
        nullTextSlot = gid
        gid

    private def absorbMixed(batch: ColumnBatch, keys: Vector[Int], ordinals: Vector[Int]): Unit =
      val rows = batch.length
      val keyOrds = keys.toArray
      val kindAt = kinds.toArray
      val rowHash = new Array[Int](rows)
      val read = new BatchKeys(width, marks, rows)
      var k = 0
      while k < width do
        if text(k) then
          val column = textColumn(batch, keyOrds(k))
          val ids = interns(k).idsOf(column)
          read.values(k) = new Array[Long](rows)
          readTexts(column, ids, k, read, rowHash)
        else
          val side = WideGroupPair.readKeys(batch, keyOrds(k), kindAt(k))
          read.values(k) = side.values
          read.seconds(k) = side.seconds
          read.binaries(k) = side.binaries
          markNulls(side.present, k, read.nulls)
          if binary(k) || uuid(k) then hashWide(side, k, rowHash)
          else hashNumbers(side, k, rowHash)
        k += 1
      findMixed(batch, read, rowHash, ordinals)

    private def markNulls(present: Array[Boolean], k: Int, nulls: Array[Long]): Unit =
      val bit = 1L << k
      var at = k >> 6
      var row = 0
      while row < present.length do
        if !present(row) then nulls(at) |= bit
        at += marks
        row += 1

    private def findMixed(
        batch: ColumnBatch,
        read: BatchKeys,
        rowHash: Array[Int],
        ordinals: Vector[Int],
    ): Unit =
      // Rows of one group often come one after another.
      var last = -1
      var lastHash = 0
      rowSlots.feed(batch, ordinals) { row =>
        val hash = rowHash(row)
        if last < 0 || lastHash != hash || !sameMixed(last, read, row) then
          last = slotOfMixed(read, row, hash)
          lastHash = hash
        last
      }

    // One loop to a method. The first query to reach a loop inside a larger method waits for all
    // of that method to compile.
    private def readTexts(
        column: DictUtf8Column,
        ids: Array[Int],
        k: Int,
        read: BatchKeys,
        rowHash: Array[Int],
    ): Unit =
      val codes = column.codes
      val words = column.validity.words
      val values = read.values(k)
      val none = ColumnHash.mixLong(0L)
      val intern = interns(k)
      var row = 0
      while row < rowHash.length do
        var one = none
        if Validity.isSet(words, row) then
          val id = ids(codes(row))
          values(row) = id.toLong
          one = intern.hashOf(id)
        else read.nulls(row * marks + (k >> 6)) |= 1L << k
        rowHash(row) ^= Integer.rotateLeft(scattered(one, k), 13 * k)
        row += 1

    private def hashNumbers(side: WideGroupPair.KeyLongs, k: Int, rowHash: Array[Int]): Unit =
      val values = side.values
      val present = side.present
      val none = ColumnHash.mixLong(0L)
      var row = 0
      while row < rowHash.length do
        val one = if present(row) then ColumnHash.mixLong(values(row)) else none
        rowHash(row) ^= Integer.rotateLeft(scattered(one, k), 13 * k)
        row += 1

    private def hashWide(side: WideGroupPair.KeyLongs, k: Int, rowHash: Array[Int]): Unit =
      var row = 0
      while row < rowHash.length do
        val one =
          if !side.present(row) then ColumnHash.mixLong(0L)
          else if binary(k) then ColumnHash.mixLong(side.binaries(row).hashCode.toLong)
          else mixUuid(side.values(row), side.seconds(row))
        rowHash(row) ^= Integer.rotateLeft(scattered(one, k), 13 * k)
        row += 1

    /**
     * The groups in the order they were found. In the order of the table they would be sorted by
     * hash, and a table that reads such rows while it is still small fills up in one place.
     */
    def emit(picks: Vector[(Int, Int)]): ColumnBatch =
      val keys = kinds.zipWithIndex.map { (kind, k) =>
        if text(k) then textKeys(k)
        else
          WideGroupPair.keyColumn(
            kind,
            if binary(k) then Array.emptyLongArray else keyValues(k),
            Array.empty[String],
            size,
            Arrays.copyOf(seconds(k), if uuid(k) then size else 0),
            if binary(k) then Arrays.copyOf(bins(k), size) else bins(k),
            keyPresent(k),
          )
      }
      WideGroup.laidPrefix(keys, sides, size, picks)

    /** String key `k` of each group. Ids already are codes plus one, so no string is read. */
    private def textKeys(k: Int): Column =
      val present = keyPresent(k)
      val codes = new Array[Int](size)
      var gid = 0
      while gid < size do
        if present(gid) then codes(gid) = held(gid * stride + k).toInt - 1
        gid += 1
      interns(k).column(codes, Validity.packed(present), size)

    private def keyValues(k: Int): Array[Long] =
      val values = new Array[Long](size)
      var gid = 0
      while gid < size do
        values(gid) = held(gid * stride + k)
        gid += 1
      values

    private def keyPresent(k: Int): Array[Boolean] =
      val present = new Array[Boolean](size)
      val bit = 1L << k
      var at = width + (k >> 6)
      var gid = 0
      while gid < size do
        present(gid) = (held(at) & bit) == 0L
        at += stride
        gid += 1
      present

    /** Where the search for `hash` starts. Keys of several columns leave the low bits uneven. */
    private def homeOf(hash: Int): Int = ColumnHash.mixHash(hash) & (cap - 1)

    /** The first free entry for `hash`. */
    private def freeEntry(hash: Int): Int =
      var index = homeOf(hash)
      while table(index) != 0L do index = (index + 1) & (cap - 1)
      index

    /** A new group at the free entry `at` of the table. */
    private def newGroup(at: Int, hash: Int): Int =
      val gid = size
      if gid >= groupCap then growGroups()
      if (gid + 1) * 2 > cap then
        growTable()
        table(freeEntry(hash)) = entryOf(hash, gid)
      else table(at) = entryOf(hash, gid)
      size += 1
      gid

    private def entryOf(hash: Int, gid: Int): Long = (hash.toLong << 32) | (gid + 1).toLong

    private def slotOfId(id: Int, hash: Int): Int =
      var index = homeOf(hash)
      while table(index) != 0L && !((table(index) >>> 32).toInt == hash &&
          held((table(index).toInt - 1) * stride) == id.toLong)
      do index = (index + 1) & (cap - 1)
      if table(index) != 0L then table(index).toInt - 1
      else
        val gid = newGroup(index, hash)
        held(gid * stride) = id.toLong
        gid

    private def slotOfMixed(read: BatchKeys, row: Int, hash: Int): Int =
      var index = homeOf(hash)
      while table(index) != 0L && !((table(index) >>> 32).toInt == hash &&
          sameMixed(table(index).toInt - 1, read, row))
      do index = (index + 1) & (cap - 1)
      if table(index) != 0L then table(index).toInt - 1
      else
        val gid = newGroup(index, hash)
        val at = gid * stride
        var k = 0
        while k < width do
          held(at + k) = read.values(k)(row)
          if binary(k) then
            bins(k)(gid) =
              if isNull(read, row, k) then BinaryBytes.empty else read.binaries(k)(row)
          else if uuid(k) then seconds(k)(gid) = read.seconds(k)(row)
          k += 1
        while k < stride do
          held(at + k) = read.nulls(row * marks + k - width)
          k += 1
        gid

    private def isNull(read: BatchKeys, row: Int, k: Int): Boolean =
      (read.nulls(row * marks + (k >> 6)) & (1L << k)) != 0L

    /** Whether the group has the key of the row. A null is zero, and then the marks are equal. */
    private def sameMixed(gid: Int, read: BatchKeys, row: Int): Boolean =
      val at = gid * stride
      var k = 0
      while k < width && held(at + k) == read.values(k)(row) do k += 1
      while k >= width && k < stride && held(at + k) == read.nulls(row * marks + k - width) do
        k += 1
      k == stride && (!wide || sameWide(gid, read, row))

    /** The rest of a uuid, and a binary key, which is not in `held`. */
    private def sameWide(gid: Int, read: BatchKeys, row: Int): Boolean =
      var equal = true
      var k = 0
      while equal && k < width do
        if binary(k) then
          equal = isNull(read, row, k) || bins(k)(gid).equals(read.binaries(k)(row))
        else if uuid(k) then equal = seconds(k)(gid) == read.seconds(k)(row)
        k += 1
      equal

    /** Doubles the probing table. Each entry has the whole hash, so no group is read. */
    private def growTable(): Unit =
      val old = table
      cap = Math.multiplyExact(cap, 2)
      table = new Array[Long](cap)
      var index = 0
      while index < old.length do
        val entry = old(index)
        if entry != 0L then table(freeEntry((entry >>> 32).toInt)) = entry
        index += 1

    /** Doubles group storage before a new group id is handed out. */
    private def growGroups(): Unit =
      val next = groupCap * 2
      held = Arrays.copyOf(held, Math.multiplyExact(next, stride))
      seconds =
        seconds.map(source => if source.isEmpty then source else Arrays.copyOf(source, next))
      bins = bins.map(source => if source.isEmpty then source else Arrays.copyOf(source, next))
      groupCap = next
      sides.foreach(_.resizeTo(next))

  private def mixUuid(msb: Long, lsb: Long): Int =
    ColumnHash.mixLong(msb) ^ Integer.rotateLeft(ColumnHash.mixLong(lsb), 13)

  private[columnar] def textColumn(batch: ColumnBatch, ordinal: Int): DictUtf8Column =
    columnAt(batch, ordinal) match
      case column: DictUtf8Column => column
      case other =>
        throw new IllegalStateException(s"column $ordinal is ${other.logicalType}, expected Utf8")
