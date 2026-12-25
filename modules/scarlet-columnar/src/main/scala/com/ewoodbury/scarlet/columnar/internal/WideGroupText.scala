package com.ewoodbury.scarlet.columnar.internal

import java.util.Arrays

import com.ewoodbury.scarlet.columnar.internal.WideGroup.columnAt
import com.ewoodbury.scarlet.core.{BinaryBytes, ColumnField, ColumnKind}

/**
 * Groups on a string key, or on any key list that includes a string, binary, or uuid column.
 *
 * A string is interned once. Its hash is the contents, so two batches group together when their
 * dictionary codes differ, and one code that changes string across batches does not. The row loop
 * reads that id. A single string key records `dictCode -> groupSlot` for the batch and does not
 * open a group for a dictionary string no row uses. Binary and uuid compare by value. A null key
 * is dropped unless the key list includes a binary or uuid column, which keeps one null group. An
 * empty string and an empty binary are keys. Measure nulls follow [[WideGroup]]. Output order is
 * not a contract.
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

  private final class ManyKeys(sides: Vector[Measures], kinds: Vector[ColumnKind]):
    private val rowSlots = new WideGroup.RowSlots(sides)
    private val intern = new DictIntern
    private val width = kinds.size
    private val text = kinds.map(_ == ColumnKind.Utf8).toArray
    private val binary = kinds.map(_ == ColumnKind.Binary).toArray
    private val uuid = kinds.map(_ == ColumnKind.Uuid).toArray
    private val keepNull =
      kinds.exists(kind => kind == ColumnKind.Binary || kind == ColumnKind.Uuid)
    private var cap = 16
    private var nums = Array.fill(width)(new Array[Long](cap))
    private var seconds = Array.fill(width)(new Array[Long](cap))
    private var texts = Array.fill(width)(new Array[String](cap))
    private var bins = Array.fill(width)(new Array[BinaryBytes](cap))
    private var presents = Array.fill(width)(new Array[Boolean](cap))
    private var hashes = new Array[Int](cap)
    private var used = new Array[Boolean](cap)
    private var size = 0

    /**
     * Slots recorded for the batch whose dictionary is being registered. Empty after the batch.
     */
    private var openCodes = Array.emptyIntArray

    /** Hashes a batch one key column at a time. */
    def absorb(batches: Seq[ColumnBatch], keys: Vector[Int], ordinals: Vector[Int]): Unit =
      keys match
        case Vector(key) if text(0) && !keepNull =>
          batches.foreach(batch => absorbDict(batch, key, ordinals))
        case _ =>
          batches.foreach(batch => absorbMixed(batch, keys, ordinals))

    /**
     * One string key. Dictionary ids and hashes are computed once. Only codes on valid rows open a
     * group. After that, the measure loop reads `codeSlot(codes(row))`.
     */
    private def absorbDict(batch: ColumnBatch, key: Int, ordinals: Vector[Int]): Unit =
      val column = textColumn(batch, key)
      val dictionary = column.dictionary
      val codes = column.codes
      val words = column.validity.words
      val rows = column.length
      val codeSlot = new Array[Int](dictionary.length)
      Arrays.fill(codeSlot, -1)
      val codeId = new Array[Int](dictionary.length)
      val codeHash = new Array[Int](dictionary.length)
      if dictionary.length <= rows then
        var code = 0
        while code < dictionary.length do
          val id = intern.idOf(dictionary(code))
          codeId(code) = id
          codeHash(code) = intern.hashOf(id)
          code += 1
      openCodes = codeSlot
      try
        var row = 0
        while row < rows do
          if Validity.isSet(words, row) then
            val code = codes(row)
            if codeSlot(code) < 0 then
              if codeId(code) == 0 then
                val id = intern.idOf(dictionary(code))
                codeId(code) = id
                codeHash(code) = intern.hashOf(id)
              codeSlot(code) = slotOfId(dictionary(code), codeId(code), codeHash(code))
          row += 1
        rowSlots.feed(batch, ordinals) { row =>
          if Validity.isSet(words, row) then codeSlot(codes(row)) else -1
        }
      finally openCodes = Array.emptyIntArray

    private def absorbMixed(batch: ColumnBatch, keys: Vector[Int], ordinals: Vector[Int]): Unit =
      if kinds.forall(_ == ColumnKind.Utf8) then absorbAllText(batch, keys, ordinals)
      else
        val (columns, ids, others, rowHash, absent) = readSides(batch, keys)
        rowSlots.feed(batch, ordinals) { row =>
          if absent(row) && !keepNull then -1
          else slotOfMixed(columns, ids, others, row, rowHash(row))
        }

    /**
     * All keys are dictionary-encoded text and null keys drop, so a row is identified by its
     * dictionary codes. When the product of the dictionary sizes is small, one dense table maps
     * the mixed-radix code to its slot and repeat rows never probe the hash table.
     */
    private def absorbAllText(batch: ColumnBatch, keys: Vector[Int], ordinals: Vector[Int]): Unit =
      val keyOrds = keys.toArray
      val rows = batch.length
      val columns = new Array[DictUtf8Column](width)
      val ids = new Array[Array[Int]](width)
      val rowHash = new Array[Int](rows)
      val absent = new Array[Boolean](rows)
      var k = 0
      while k < width do
        val column = textColumn(batch, keyOrds(k))
        val columnIds = DictCode.map(column, 0)(intern.idOf)
        columns(k) = column
        ids(k) = columnIds
        val codes = column.codes
        val words = column.validity.words
        var row = 0
        while row < rows do
          val one =
            if !Validity.isSet(words, row) then
              absent(row) = true
              ColumnHash.mixLong(0L)
            else intern.hashOf(columnIds(codes(row)))
          val spread = if k <= 2 then one else one * (0x9e3779b1 + 2 * k)
          rowHash(row) ^= Integer.rotateLeft(spread, 13 * k)
          row += 1
        k += 1
      val tableSize = denseSize(columns)
      if tableSize <= 0 then
        rowSlots.feed(batch, ordinals) { row =>
          if absent(row) then -1
          else slotOfMixed(columns, ids, Array.empty, row, rowHash(row))
        }
      else
        val codeSlot = new Array[Int](tableSize)
        Arrays.fill(codeSlot, -1)
        var row = 0
        while row < rows do
          if !absent(row) then
            val at = composite(columns, row)
            if codeSlot(at) < 0 then
              codeSlot(at) = slotOfMixed(columns, ids, Array.empty, row, rowHash(row))
          row += 1
        rowSlots.feed(batch, ordinals) { row =>
          if absent(row) then -1 else codeSlot(composite(columns, row))
        }

    /** Product of dictionary sizes, or -1 when it is empty or too large for a dense table. */
    private def denseSize(columns: Array[DictUtf8Column]): Int =
      var product = 1L
      var k = 0
      while k < width do
        val size = columns(k).dictionary.length
        if size <= 0 then return -1
        product *= size
        if product > 65536L then return -1
        k += 1
      product.toInt

    private def composite(columns: Array[DictUtf8Column], row: Int): Int =
      var at = 0
      var k = 0
      while k < width do
        at = at * columns(k).dictionary.length + columns(k).codes(row)
        k += 1
      at

    /**
     * Reads every key side once into flat arrays, alongside the per-row hash and absence flags.
     * Text sides keep their dictionary column and interned ids; other kinds keep their
     * [[WideGroupPair.KeyLongs]] view. No per-key `Option` is built.
     */
    private def readSides(
        batch: ColumnBatch,
        keys: Vector[Int],
    ): (
        Array[DictUtf8Column],
        Array[Array[Int]],
        Array[WideGroupPair.KeyLongs],
        Array[Int],
        Array[Boolean],
    ) =
      val keyOrds = keys.toArray
      val rows = batch.length
      val columns = new Array[DictUtf8Column](width)
      val ids = new Array[Array[Int]](width)
      val others = new Array[WideGroupPair.KeyLongs](width)
      val rowHash = new Array[Int](rows)
      val absent = new Array[Boolean](rows)
      val kindAt = kinds.toArray
      var k = 0
      while k < width do
        if text(k) then
          val column = textColumn(batch, keyOrds(k))
          val columnIds = DictCode.map(column, 0)(intern.idOf)
          columns(k) = column
          ids(k) = columnIds
          val codes = column.codes
          val words = column.validity.words
          var row = 0
          while row < rows do
            val one =
              if !Validity.isSet(words, row) then
                absent(row) = true
                ColumnHash.mixLong(0L)
              else intern.hashOf(columnIds(codes(row)))
            // 13k wraps at k = 3 (rotations are mod 32), so a fourth key on spreads by an odd
            // multiply; keys 0..2 keep the two-key and one-key hashes.
            val spread = if k <= 2 then one else one * (0x9e3779b1 + 2 * k)
            rowHash(row) ^= Integer.rotateLeft(spread, 13 * k)
            row += 1
        else
          val side = WideGroupPair.readKeys(batch, keyOrds(k), kindAt(k))
          others(k) = side
          var row = 0
          while row < rows do
            val one =
              if !side.present(row) then
                absent(row) = true
                ColumnHash.mixLong(0L)
              else if binary(k) then ColumnHash.mixLong(side.binaries(row).hashCode.toLong)
              else if uuid(k) then mixUuid(side.values(row), side.seconds(row))
              else ColumnHash.mixLong(side.values(row))
            val spread = if k <= 2 then one else one * (0x9e3779b1 + 2 * k)
            rowHash(row) ^= Integer.rotateLeft(spread, 13 * k)
            row += 1
        k += 1
      (columns, ids, others, rowHash, absent)

    def emit(picks: Vector[(Int, Int)]): ColumnBatch =
      val slots = WideGroup.liveSlots(used, size)
      val keys = kinds.zipWithIndex.map { (kind, k) =>
        val keyNums = WideGroup.picked(slots, nums(k))
        val keyTexts = WideGroup.picked(slots, texts(k))
        val keySeconds = WideGroup.picked(slots, seconds(k))
        val keyBins = WideGroup.picked(slots, bins(k))
        val keyPresents = WideGroup.picked(slots, presents(k))
        WideGroupPair.keyColumn(kind, keyNums, keyTexts, size, keySeconds, keyBins, keyPresents)
      }
      WideGroup.laid(keys, sides, slots, picks)

    private def slotOfId(text: String, id: Int, hash: Int): Int =
      if (size + 1) * 10 > cap * 7 then grow()
      var index = hash & (cap - 1)
      while used(index) && !(hashes(index) == hash && nums(0)(index) == id.toLong) do
        index = (index + 1) & (cap - 1)
      if !used(index) then
        used(index) = true
        hashes(index) = hash
        presents(0)(index) = true
        texts(0)(index) = text
        nums(0)(index) = id.toLong
        size += 1
      index

    private def slotOfMixed(
        columns: Array[DictUtf8Column],
        ids: Array[Array[Int]],
        others: Array[WideGroupPair.KeyLongs],
        row: Int,
        hash: Int,
    ): Int =
      if (size + 1) * 10 > cap * 7 then grow()
      var index = hash & (cap - 1)
      while used(index) && !(hashes(index) == hash && sameMixed(index, columns, ids, others, row))
      do index = (index + 1) & (cap - 1)
      if !used(index) then
        used(index) = true
        hashes(index) = hash
        var k = 0
        while k < width do
          if text(k) then
            val column = columns(k)
            val presentRow = column.isValid(row)
            presents(k)(index) = presentRow
            if !presentRow then texts(k)(index) = ""
            else
              val code = column.codes(row)
              texts(k)(index) = column.dictionary(code)
              nums(k)(index) = ids(k)(code).toLong
          else
            val read = others(k)
            val presentRow = read.present(row)
            presents(k)(index) = presentRow
            if !presentRow then
              if binary(k) then bins(k)(index) = BinaryBytes.empty
              else if uuid(k) then
                nums(k)(index) = 0L
                seconds(k)(index) = 0L
              else nums(k)(index) = 0L
            else if binary(k) then bins(k)(index) = read.binaries(row)
            else if uuid(k) then
              nums(k)(index) = read.values(row)
              seconds(k)(index) = read.seconds(row)
            else nums(k)(index) = read.values(row)
          k += 1
        size += 1
      index

    private def sameMixed(
        index: Int,
        columns: Array[DictUtf8Column],
        ids: Array[Array[Int]],
        others: Array[WideGroupPair.KeyLongs],
        row: Int,
    ): Boolean =
      var equal = true
      var k = 0
      while equal && k < width do
        if text(k) then
          val column = columns(k)
          equal =
            if keepNull && presents(k)(index) != column.isValid(row) then false
            else if !presents(k)(index) then true
            else nums(k)(index) == ids(k)(column.codes(row)).toLong
        else
          val read = others(k)
          equal =
            if keepNull && presents(k)(index) != read.present(row) then false
            else if !presents(k)(index) then true
            else if binary(k) then bins(k)(index).equals(read.binaries(row))
            else if uuid(k) then
              nums(k)(index) == read.values(row) &&
              seconds(k)(index) == read.seconds(row)
            else nums(k)(index) == read.values(row)
        k += 1
      equal

    /** Stored keys are distinct, so a grow only moves each one to a free slot of its hash. */
    private def grow(): Unit =
      val (oldCap, oldUsed, oldNums, oldSeconds, oldTexts, oldBins, oldPresents, oldHashes) =
        (cap, used, nums, seconds, texts, bins, presents, hashes)
      val mapping = new Array[Int](oldCap)
      Arrays.fill(mapping, -1)
      cap *= 2
      nums = Array.fill(width)(new Array[Long](cap))
      seconds = Array.fill(width)(new Array[Long](cap))
      texts = Array.fill(width)(new Array[String](cap))
      bins = Array.fill(width)(new Array[BinaryBytes](cap))
      presents = Array.fill(width)(new Array[Boolean](cap))
      hashes = new Array[Int](cap)
      used = new Array[Boolean](cap)
      var row = 0
      while row < oldCap do
        if oldUsed(row) then
          var index = oldHashes(row) & (cap - 1)
          while used(index) do index = (index + 1) & (cap - 1)
          used(index) = true
          hashes(index) = oldHashes(row)
          var k = 0
          while k < width do
            // Only the arrays a kind writes are ever read back; skip the rest.
            if text(k) then
              nums(k)(index) = oldNums(k)(row)
              texts(k)(index) = oldTexts(k)(row)
            else if binary(k) then bins(k)(index) = oldBins(k)(row)
            else if uuid(k) then
              nums(k)(index) = oldNums(k)(row)
              seconds(k)(index) = oldSeconds(k)(row)
            else nums(k)(index) = oldNums(k)(row)
            presents(k)(index) = oldPresents(k)(row)
            k += 1
          mapping(row) = index
        row += 1
      var code = 0
      while code < openCodes.length do
        val old = openCodes(code)
        if old >= 0 then
          val moved = mapping(old)
          if moved < 0 then throw new IllegalStateException(s"group slot $old was not moved")
          openCodes(code) = moved
        code += 1
      rowSlots.reindex(mapping, oldCap, cap)

  private def mixUuid(msb: Long, lsb: Long): Int =
    ColumnHash.mixLong(msb) ^ Integer.rotateLeft(ColumnHash.mixLong(lsb), 13)

  private[columnar] def textColumn(batch: ColumnBatch, ordinal: Int): DictUtf8Column =
    columnAt(batch, ordinal) match
      case column: DictUtf8Column => column
      case other =>
        throw new IllegalStateException(s"column $ordinal is ${other.logicalType}, expected Utf8")
