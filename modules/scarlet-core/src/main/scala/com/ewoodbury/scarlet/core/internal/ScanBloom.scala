package com.ewoodbury.scarlet.core.internal

import scala.annotation.tailrec

import com.ewoodbury.scarlet.core.{BinaryBytes, Cell, ColumnKind}

/**
 * A blocked bloom filter over build-side join keys, carried to a probe scan so the scan can drop
 * rows whose key is definitely absent before payload columns are decoded. A null key is never
 * dropped by the scan; the join keeps its own null handling. This type is shared by the runtime
 * filter builder (columnar) and the scan-side evaluation (parquet), so both hash identically.
 * `others` are filters of more joins, by the name of the column each one tests. A scan may leave
 * them out.
 */
private[scarlet] final class ScanBloom(
    val kind: ColumnKind,
    val blocks: Array[Long],
    bits: Array[Long] = Array.emptyLongArray,
    base: Long = 0L,
    val others: Vector[(String, ScanBloom)] = Vector.empty,
):
  /** The same filter with the filters of more joins. */
  def and(more: Vector[(String, ScanBloom)]): ScanBloom =
    if more.isEmpty then this else new ScanBloom(kind, blocks, bits, base, others ++ more)

  /** What the arrays of this filter take, without those of `others`. */
  def bytes: Long = HeapArrays.bytes(blocks.length, 8) + HeapArrays.bytes(bits.length, 8)

  private val mask = blocks.length - 1
  private val exact = bits.length > 0
  private val span = bits.length.toLong * 64L

  /** Membership of an integer-like key: exact on a dense build range, else the bloom. */
  def has(value: Long): Boolean =
    if exact then
      val at = value - base
      at >= 0L && at < span && (bits((at >>> 6).toInt) & (1L << (at & 63L))) != 0L
    else mightContain(ScanBloom.mix64(value))

  /**
   * Writes the rows of `sel(0 until count)` whose key may be present to `out`; returns how many.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  def selectInts(values: Array[Int], sel: Array[Int], count: Int, out: Array[Int]): Int =
    var kept = 0
    var i = 0
    if exact then
      val words = bits
      while i < count do
        val row = sel(i)
        val at = values(row).toLong - base
        out(kept) = row
        if java.lang.Long.compareUnsigned(at, span) < 0 then
          kept += (words((at >>> 6).toInt) >>> at).toInt & 1
        i += 1
    else
      val table = blocks
      while i < count do
        val row = sel(i)
        val hash = ScanBloom.mix64(values(row).toLong)
        val wanted = ScanBloom.bitMask(hash)
        out(kept) = row
        kept += (if (table(ScanBloom.blockIndex(hash, mask)) & wanted) == wanted then 1 else 0)
        i += 1
    kept

  /**
   * Writes the rows of `sel(0 until count)` whose key may be present to `out`; returns how many.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  def selectLongs(values: Array[Long], sel: Array[Int], count: Int, out: Array[Int]): Int =
    var kept = 0
    var i = 0
    if exact then
      val words = bits
      while i < count do
        val row = sel(i)
        val at = values(row) - base
        out(kept) = row
        if java.lang.Long.compareUnsigned(at, span) < 0 then
          kept += (words((at >>> 6).toInt) >>> at).toInt & 1
        i += 1
    else
      val table = blocks
      while i < count do
        val row = sel(i)
        val hash = ScanBloom.mix64(values(row))
        val wanted = ScanBloom.bitMask(hash)
        out(kept) = row
        kept += (if (table(ScanBloom.blockIndex(hash, mask)) & wanted) == wanted then 1 else 0)
        i += 1
    kept

  def mightContain(hash: Long): Boolean =
    val bits = ScanBloom.bitMask(hash)
    (blocks(ScanBloom.blockIndex(hash, mask)) & bits) == bits

private[scarlet] object ScanBloom:

  private val FnvOffset: Long = 0xcbf29ce484222325L
  private val FnvPrime: Long = 0x100000001b3L

  def blockIndex(hash: Long, mask: Int): Int =
    (hash ^ (hash >>> 32)).toInt & mask

  def bitMask(hash: Long): Long =
    val mixed = hash ^ (hash >>> 29) ^ (hash >>> 47)
    (1L << ((mixed & 63L).toInt)) |
      (1L << (((mixed >>> 6) & 63L).toInt)) |
      (1L << (((mixed >>> 12) & 63L).toInt))

  def mix64(value: Long): Long =
    val first = (value ^ (value >>> 33)) * 0xff51afd7ed558ccdL
    val second = (first ^ (first >>> 33)) * 0xc4ceb9fe1a85ec53L
    second ^ (second >>> 33)

  def hashUuid(msb: Long, lsb: Long): Long =
    mix64(msb ^ mix64(lsb))

  @tailrec
  def hashString(text: String, index: Int = 0, hash: Long = FnvOffset): Long =
    if index >= text.length then mix64(hash)
    else hashString(text, index + 1, (hash ^ text.charAt(index).toLong) * FnvPrime)

  @tailrec
  def hashBytes(
      bytes: Array[Byte],
      start: Int,
      length: Int,
      index: Int = 0,
      hash: Long = FnvOffset,
  ): Long =
    if index >= length then mix64(hash)
    else
      hashBytes(
        bytes,
        start,
        length,
        index + 1,
        (hash ^ bytes(start + index).toLong) * FnvPrime,
      )

  /** The bloom hash of one decoded key cell, or `None` for a kind the bloom does not cover. */
  def hashCell(cell: Cell): Option[Long] = cell match
    case Cell.Int32(value) => Some(mix64(value.toLong))
    case Cell.Int64(value) => Some(mix64(value))
    case Cell.Date(days) => Some(mix64(days.toLong))
    case Cell.Timestamp(micros) => Some(mix64(micros))
    case Cell.Time(micros) => Some(mix64(micros))
    case Cell.Utf8(value) => Some(hashString(value))
    case Cell.Binary(bytes) => Some(hashBinaryBytes(bytes))
    case Cell.Uuid(msb, lsb) => Some(hashUuid(msb, lsb))
    case _ => None

  private def hashBinaryBytes(bytes: BinaryBytes): Long =
    val data = bytes.toArray
    hashBytes(data, 0, data.length)
