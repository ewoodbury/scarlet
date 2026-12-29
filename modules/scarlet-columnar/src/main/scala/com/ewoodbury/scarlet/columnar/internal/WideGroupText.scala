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
 * Groups have dense ids in first-seen order. Key arrays and measure accumulators are indexed by
 * group id and are append-only; only the probing `table` moves on growth, reinserted in old table
 * order so the emitted slot order is unchanged.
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
      top: Option[GroupTop],
  ): ColumnBatch =
    val table = new ManyKeys(sides, keys.map(WideGroup.fieldKind(fields, _)))
    table.absorb(batches, keys, ordinals)
    table.emit(picks, top)

  /** Per-batch reads for the mixed-key loop, one entry per key, resolved once per batch. */
  private final class BatchKeys(
      val textCols: Array[DictUtf8Column],
      val textIds: Array[Array[Int]],
      val values: Array[Array[Long]],
      val seconds: Array[Array[Long]],
      val binaries: Array[Array[BinaryBytes]],
      val present: Array[Array[Boolean]],
  )

  private object BatchKeys:
    def empty(width: Int): BatchKeys = new BatchKeys(
      textCols = new Array[DictUtf8Column](width),
      textIds = new Array[Array[Int]](width),
      values = new Array[Array[Long]](width),
      seconds = new Array[Array[Long]](width),
      binaries = new Array[Array[BinaryBytes]](width),
      present = new Array[Array[Boolean]](width),
    )

  /** The most code combinations [[ManyKeys.absorbSmall]] gives an entry each. */
  private val SmallCombinations = 4096L

  /**
   * 13k wraps at k = 3 (rotations are mod 32), so a fourth key on spreads by an odd multiply; keys
   * 0..2 keep the two-key and one-key hashes.
   */
  private inline def spread(hash: Int, k: Int): Int =
    if k <= 2 then hash else hash * (0x9e3779b1 + 2 * k)

  private[columnar] final class ManyKeys(sides: Vector[Measures], kinds: Vector[ColumnKind]):
    // Room for [[absorbSmall]], kept from batch to batch.
    private var combined = Array.emptyIntArray
    private var founds = Array.emptyIntArray

    Measures.share(sides)
    // The group of each row of a batch.
    private var rowSlots = Array.emptyIntArray
    private val width = kinds.size
    private val text = kinds.map(_ == ColumnKind.Utf8).toArray
    // One table for each string key. Its strings are the dictionary of the key column that comes
    // out, and `nums` holds each group's id in it.
    private val interns = Array.fill(width)(new DictIntern)
    private val binary = kinds.map(_ == ColumnKind.Binary).toArray
    private val uuid = kinds.map(_ == ColumnKind.Uuid).toArray
    private var nullTextSlot = -1
    private var cap = 16
    private var groupCap = 16
    // The hash of a group above its id plus one, or 0. A probe of another group, and growing the
    // table, then read nothing else.
    private var table = new Array[Long](cap)
    private var nums = Array.tabulate(width)(k =>
      if binary(k) then Array.emptyLongArray else new Array[Long](groupCap),
    )
    private var seconds = Array.tabulate(width)(k =>
      if uuid(k) then new Array[Long](groupCap) else Array.emptyLongArray,
    )
    private var bins = Array.tabulate(width)(k =>
      if binary(k) then new Array[BinaryBytes](groupCap) else Array.empty[BinaryBytes],
    )
    // Every key list keeps its null group, so a null component is a distinct key value.
    private var presents = Array.fill(width)(new Array[Boolean](groupCap))
    private var size = 0
    // The dictionary of the last single string key, and the group of each code seen in it.
    private var slotDictionary = Texts.empty
    private var dictionarySlots = Array.emptyIntArray

    def groups: Int = size

    /** Finds the group of every row, which never moves, and then adds one measure at a time. */
    private inline def feed(batch: ColumnBatch, ordinals: Vector[Int])(
        inline slotAt: Int => Int,
    ): Unit =
      val rows = batch.length
      if rowSlots.length < rows then rowSlots = new Array[Int](rows)
      val found = rowSlots
      var row = 0
      while row < rows do
        found(row) = slotAt(row)
        row += 1
      Measures.takeFound(sides, ordinals, batch, found)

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
          val read = BatchKeys.empty(width)
          var k = 0
          while k < width do
            combine(columns(k), rows, at)
            read.textCols(k) = columns(k)
            read.textIds(k) = interns(k).idsOf(columns(k))
            k += 1
          feedSmall(batch, ordinals, read, at, founds)
          true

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
        read: BatchKeys,
        at: Array[Int],
        found: Array[Int],
    ): Unit =
      feed(batch, ordinals) { row =>
        val known = found(at(row))
        if known != 0 then known - 1 else openSmall(read, row, at(row), found)
      }

    /** The slot of the first row of its combination in the batch. */
    private def openSmall(read: BatchKeys, row: Int, at: Int, found: Array[Int]): Int =
      val slot = slotOfMixed(read, row, textHash(read, row))
      found(at) = slot + 1
      slot

    /** The row hash [[absorbMixed]] gives a key list of strings. */
    private def textHash(read: BatchKeys, row: Int): Int =
      var hash = 0
      var k = 0
      while k < width do
        val column = read.textCols(k)
        val one =
          if !Validity.isSet(column.validity.words, row) then ColumnHash.mixLong(0L)
          else interns(k).hashOf(read.textIds(k)(column.codes(row)))
        hash ^= Integer.rotateLeft(spread(one, k), 13 * k)
        k += 1
      hash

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
      feed(batch, ordinals) { row =>
        if Validity.isSet(words, row) then codeSlot(codes(row)) else nullTextSlotOf()
      }

    /** The one group id for null text keys, allocated on first use. */
    private def nullTextSlotOf(): Int =
      if (nullTextSlot >= 0) then nullTextSlot
      else
        if (size + 1) * 10 > cap * 7 then growTable()
        var index = 0
        while table(index) != 0L do index = (index + 1) & (cap - 1)
        val gid = size
        ensureGroupCapacity()
        table(index) = entryOf(gid, 0)
        presents(0)(gid) = false
        nums(0)(gid) = 0L
        size += 1
        nullTextSlot = gid
        gid

    private def absorbMixed(batch: ColumnBatch, keys: Vector[Int], ordinals: Vector[Int]): Unit =
      val rows = batch.length
      val keyOrds = keys.toArray
      val kindAt = kinds.toArray
      val rowHash = new Array[Int](rows)
      val read = BatchKeys.empty(width)
      var k = 0
      while k < width do
        if text(k) then
          val column = textColumn(batch, keyOrds(k))
          val ids = interns(k).idsOf(column)
          read.textCols(k) = column
          read.textIds(k) = ids
          hashTexts(column, ids, k, rowHash)
        else
          val side = WideGroupPair.readKeys(batch, keyOrds(k), kindAt(k))
          read.values(k) = side.values
          read.seconds(k) = side.seconds
          read.binaries(k) = side.binaries
          read.present(k) = side.present
          if binary(k) || uuid(k) then hashWide(side, k, rowHash)
          else hashNumbers(side, k, rowHash)
        k += 1
      findMixed(batch, read, rowHash, ordinals)

    private def findMixed(
        batch: ColumnBatch,
        read: BatchKeys,
        rowHash: Array[Int],
        ordinals: Vector[Int],
    ): Unit =
      // Rows of one group often come one after another.
      var last = -1
      var lastHash = 0
      feed(batch, ordinals) { row =>
        val hash = rowHash(row)
        if last < 0 || lastHash != hash || !sameMixed(last, read, row) then
          last = slotOfMixed(read, row, hash)
          lastHash = hash
        last
      }

    // One loop to a method. The first query to reach a loop inside a larger method waits for all
    // of that method to compile.
    private def hashTexts(
        column: DictUtf8Column,
        ids: Array[Int],
        k: Int,
        rowHash: Array[Int],
    ): Unit =
      val codes = column.codes
      val words = column.validity.words
      val none = ColumnHash.mixLong(0L)
      val intern = interns(k)
      var row = 0
      while row < rowHash.length do
        val one = if Validity.isSet(words, row) then intern.hashOf(ids(codes(row))) else none
        rowHash(row) ^= Integer.rotateLeft(spread(one, k), 13 * k)
        row += 1

    private def hashNumbers(side: WideGroupPair.KeyLongs, k: Int, rowHash: Array[Int]): Unit =
      val values = side.values
      val present = side.present
      val none = ColumnHash.mixLong(0L)
      var row = 0
      while row < rowHash.length do
        val one = if present(row) then ColumnHash.mixLong(values(row)) else none
        rowHash(row) ^= Integer.rotateLeft(spread(one, k), 13 * k)
        row += 1

    private def hashWide(side: WideGroupPair.KeyLongs, k: Int, rowHash: Array[Int]): Unit =
      var row = 0
      while row < rowHash.length do
        val one =
          if !side.present(row) then ColumnHash.mixLong(0L)
          else if binary(k) then ColumnHash.mixLong(side.binaries(row).hashCode.toLong)
          else mixUuid(side.values(row), side.seconds(row))
        rowHash(row) ^= Integer.rotateLeft(spread(one, k), 13 * k)
        row += 1

    def emit(picks: Vector[(Int, Int)], top: Option[GroupTop]): ColumnBatch =
      val all = new Array[Int](size)
      var cursor = 0
      var index = 0
      while index < cap do
        if table(index) != 0L then
          all(cursor) = groupOf(table(index))
          cursor += 1
        index += 1
      val slots = top.fold(all)(_.of(all, width, sides, picks))
      val keys = kinds.zipWithIndex.map { (kind, k) =>
        if text(k) then textKeys(slots, k)
        else
          WideGroupPair.keyColumn(
            kind,
            Picked.of(slots, nums(k)),
            Array.empty[String],
            slots.length,
            Picked.of(slots, seconds(k)),
            Picked.of(slots, bins(k)),
            Picked.of(slots, presents(k)),
          )
      }
      WideGroup.laid(keys, sides, slots, picks)

    /** String key `k` of each slot. Ids already are codes plus one, so no string is read. */
    private def textKeys(slots: Array[Int], k: Int): Column =
      val ids = nums(k)
      val present = presents(k)
      val codes = new Array[Int](slots.length)
      val valid = new Array[Boolean](slots.length)
      var row = 0
      while row < slots.length do
        val gid = slots(row)
        if present(gid) then
          valid(row) = true
          codes(row) = ids(gid).toInt - 1
        row += 1
      interns(k).column(codes, Validity.packed(valid), slots.length)

    private def slotOfId(id: Int, hash: Int): Int =
      if (size + 1) * 10 > cap * 7 then growTable()
      var index = hash & (cap - 1)
      var entry = table(index)
      while entry != 0L && !(hashIn(entry) == hash && nums(0)(groupOf(entry)) == id.toLong) do
        index = (index + 1) & (cap - 1)
        entry = table(index)
      if entry == 0L then
        val gid = size
        ensureGroupCapacity()
        table(index) = entryOf(gid, hash)
        presents(0)(gid) = true
        nums(0)(gid) = id.toLong
        size += 1
        gid
      else groupOf(entry)

    private def slotOfMixed(read: BatchKeys, row: Int, hash: Int): Int =
      if (size + 1) * 10 > cap * 7 then growTable()
      var index = hash & (cap - 1)
      var entry = table(index)
      while entry != 0L && !(hashIn(entry) == hash && sameMixed(groupOf(entry), read, row)) do
        index = (index + 1) & (cap - 1)
        entry = table(index)
      if entry == 0L then
        val gid = size
        ensureGroupCapacity()
        table(index) = entryOf(gid, hash)
        var k = 0
        while k < width do
          if text(k) then
            val column = read.textCols(k)
            val presentRow = column.isValid(row)
            presents(k)(gid) = presentRow
            if presentRow then nums(k)(gid) = read.textIds(k)(column.codes(row)).toLong
          else
            val presentRow = read.present(k)(row)
            presents(k)(gid) = presentRow
            if !presentRow then
              if binary(k) then bins(k)(gid) = BinaryBytes.empty
              else if uuid(k) then
                nums(k)(gid) = 0L
                seconds(k)(gid) = 0L
              else nums(k)(gid) = 0L
            else if binary(k) then bins(k)(gid) = read.binaries(k)(row)
            else if uuid(k) then
              nums(k)(gid) = read.values(k)(row)
              seconds(k)(gid) = read.seconds(k)(row)
            else nums(k)(gid) = read.values(k)(row)
          k += 1
        size += 1
        gid
      else groupOf(entry)

    private def sameMixed(gid: Int, read: BatchKeys, row: Int): Boolean =
      var equal = true
      var k = 0
      while equal && k < width do
        if text(k) then
          val column = read.textCols(k)
          val presentRow = column.isValid(row)
          equal =
            if presents(k)(gid) != presentRow then false
            else if !presents(k)(gid) then true
            else nums(k)(gid) == read.textIds(k)(column.codes(row)).toLong
        else
          val presentRow = read.present(k)(row)
          equal =
            if presents(k)(gid) != presentRow then false
            else if !presents(k)(gid) then true
            else if binary(k) then bins(k)(gid).equals(read.binaries(k)(row))
            else if uuid(k) then
              nums(k)(gid) == read.values(k)(row) && seconds(k)(gid) == read.seconds(k)(row)
            else nums(k)(gid) == read.values(k)(row)
        k += 1
      equal

    /**
     * Doubles the probing table and reinserts each group id with the hash beside it, visiting the
     * old table in slot order so the emitted order is unchanged. Key arrays and measures stay
     * indexed by group id and do not move.
     */
    private def growTable(): Unit =
      val oldCap = cap
      val oldTable = table
      cap *= 2
      table = new Array[Long](cap)
      var index = 0
      while index < oldCap do
        val entry = oldTable(index)
        if entry != 0L then
          var at = hashIn(entry) & (cap - 1)
          while table(at) != 0L do at = (at + 1) & (cap - 1)
          table(at) = entry
        index += 1

    /** Doubles group storage before a new group id is handed out. */
    private def ensureGroupCapacity(): Unit =
      if size >= groupCap then
        val next = groupCap * 2
        nums = nums.map(source => if source.isEmpty then source else Arrays.copyOf(source, next))
        seconds =
          seconds.map(source => if source.isEmpty then source else Arrays.copyOf(source, next))
        bins = bins.map(source => if source.isEmpty then source else Arrays.copyOf(source, next))
        presents =
          presents.map(source => if source.isEmpty then source else Arrays.copyOf(source, next))
        groupCap = next
        sides.foreach(_.resizeTo(next))

  private def entryOf(gid: Int, hash: Int): Long = (hash.toLong << 32) | (gid + 1).toLong

  private def groupOf(entry: Long): Int = entry.toInt - 1

  private def hashIn(entry: Long): Int = (entry >>> 32).toInt

  private def mixUuid(msb: Long, lsb: Long): Int =
    ColumnHash.mixLong(msb) ^ Integer.rotateLeft(ColumnHash.mixLong(lsb), 13)

  private[columnar] def textColumn(batch: ColumnBatch, ordinal: Int): DictUtf8Column =
    columnAt(batch, ordinal) match
      case column: DictUtf8Column => column
      case other =>
        throw new IllegalStateException(s"column $ordinal is ${other.logicalType}, expected Utf8")
