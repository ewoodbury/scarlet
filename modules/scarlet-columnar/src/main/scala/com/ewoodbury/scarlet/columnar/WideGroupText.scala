package com.ewoodbury.scarlet.columnar

import java.util.Arrays

import com.ewoodbury.scarlet.columnar.WideGroup.columnAt
import com.ewoodbury.scarlet.core.{BinaryBytes, ColumnField, ColumnKind}

/**
 * Groups on a string key, or on any key list that includes a string, binary, or uuid column.
 *
 * The hash is of the string contents, binary bytes, or both uuid halves, so two batches group
 * together even when their dictionary codes differ. Binary and uuid compare by value. A null key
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
      sides: Vector[WideGroup.Measures],
      picks: Vector[(Int, Int)],
  ): ColumnBatch =
    val table = new ManyKeys(sides, keys.map(WideGroup.fieldKind(fields, _)))
    table.absorb(batches, keys, ordinals)
    table.emit(picks)

  private final class ManyKeys(sides: Vector[WideGroup.Measures], kinds: Vector[ColumnKind]):
    private val rowSlots = new WideGroup.RowSlots(sides)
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

    /** Hashes a batch one key column at a time. */
    def absorb(batches: Seq[ColumnBatch], keys: Vector[Int], ordinals: Vector[Int]): Unit =
      batches.foreach { batch =>
        val rows = batch.length
        val read =
          keys.lazyZip(kinds).map((key, kind) => WideGroupPair.readKeys(batch, key, kind)).toArray
        val (rowHash, absent) = (new Array[Int](rows), new Array[Boolean](rows))
        var k = 0
        while k < width do
          val side = read(k)
          var row = 0
          while row < rows do
            val one =
              if !side.present(row) then
                absent(row) = true
                mixLong(0L)
              else if text(k) then mix(side.texts(row))
              else if binary(k) then mixLong(side.binaries(row).hashCode.toLong)
              else if uuid(k) then mixUuid(side.values(row), side.seconds(row))
              else mixLong(side.values(row))
            // 13k wraps at k = 3 (rotations are mod 32), so a fourth key on spreads by an odd
            // multiply; keys 0..2 keep the two-key and one-key hashes.
            val spread = if k <= 2 then one else one * (0x9e3779b1 + 2 * k)
            rowHash(row) ^= Integer.rotateLeft(spread, 13 * k)
            row += 1
          k += 1
        rowSlots.feed(batch, ordinals)(row =>
          if absent(row) && !keepNull then -1 else slotOf(read, row, rowHash(row)),
        )
      }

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

    private def slotOf(read: Array[WideGroupPair.KeyLongs], row: Int, hash: Int): Int =
      if (size + 1) * 10 > cap * 7 then grow()
      var index = hash & (cap - 1)
      while used(index) && !(hashes(index) == hash && same(index, read, row)) do
        index = (index + 1) & (cap - 1)
      if !used(index) then
        used(index) = true
        hashes(index) = hash
        var k = 0
        while k < width do
          val presentRow = read(k).present(row)
          presents(k)(index) = presentRow
          if !presentRow then
            if text(k) then texts(k)(index) = ""
            else if binary(k) then bins(k)(index) = BinaryBytes.empty
            else if uuid(k) then
              nums(k)(index) = 0L
              seconds(k)(index) = 0L
            else nums(k)(index) = 0L
          else if text(k) then texts(k)(index) = read(k).texts(row)
          else if binary(k) then bins(k)(index) = read(k).binaries(row)
          else if uuid(k) then
            nums(k)(index) = read(k).values(row)
            seconds(k)(index) = read(k).seconds(row)
          else nums(k)(index) = read(k).values(row)
          k += 1
        size += 1
      index

    private def same(index: Int, read: Array[WideGroupPair.KeyLongs], row: Int): Boolean =
      var equal = true
      var k = 0
      while equal && k < width do
        equal =
          if keepNull && presents(k)(index) != read(k).present(row) then false
          else if !presents(k)(index) then true
          else if text(k) then texts(k)(index).equals(read(k).texts(row))
          else if binary(k) then bins(k)(index).equals(read(k).binaries(row))
          else if uuid(k) then
            nums(k)(index) == read(k).values(row) &&
            seconds(k)(index) == read(k).seconds(row)
          else nums(k)(index) == read(k).values(row)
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
            nums(k)(index) = oldNums(k)(row)
            seconds(k)(index) = oldSeconds(k)(row)
            texts(k)(index) = oldTexts(k)(row)
            bins(k)(index) = oldBins(k)(row)
            presents(k)(index) = oldPresents(k)(row)
            k += 1
          mapping(row) = index
        row += 1
      rowSlots.reindex(mapping, oldCap, cap)

  private def mix(text: String): Int =
    var hash = 0x811c9dc5
    var index = 0
    while index < text.length do
      hash ^= text.charAt(index).toInt
      hash *= 0x01000193
      index += 1
    hash

  private def mixLong(key: Long): Int =
    val mixed = key * 0x9e3779b97f4a7c15L
    val folded = mixed ^ (mixed >>> 32)
    folded.toInt

  private def mixUuid(msb: Long, lsb: Long): Int =
    mixLong(msb) ^ Integer.rotateLeft(mixLong(lsb), 13)

  private[columnar] def textColumn(batch: ColumnBatch, ordinal: Int): DictUtf8Column =
    columnAt(batch, ordinal) match
      case column: DictUtf8Column => column
      case other =>
        throw new IllegalStateException(s"column $ordinal is ${other.logicalType}, expected Utf8")
