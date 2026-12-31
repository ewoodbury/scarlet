package com.ewoodbury.scarlet.parquet.internal

import com.ewoodbury.scarlet.core.internal.ScarletFailure

/**
 * One raw Snappy block, decompressed only as far as it is read. A Parquet page can hold a whole
 * column chunk, and a scan often stops early in it or keeps none of its last rows.
 *
 * Every read and write goes through a bounds-checked view, so a corrupt block fails and cannot
 * reach outside the two arrays.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[parquet] final class SnappyPage:
  import SnappyPage.*

  private var in: Array[Byte] = Array.emptyByteArray
  private var inAt = 0
  private var inEnd = 0
  private var out: Array[Byte] = Array.emptyByteArray
  private var first = 0
  private var outAt = 0
  private var outEnd = 0

  /** The bytes of the output array before this index are decompressed. */
  def ready: Int = outAt

  /**
   * Starts on the first `size` bytes of `block`, which fill `length` bytes of `target` at `at`.
   */
  def open(block: Array[Byte], size: Int, target: Array[Byte], at: Int, length: Int): Unit =
    in = block
    inEnd = size
    out = target
    first = at
    outAt = at
    outEnd = at + length
    inAt = 0
    val stated = header()
    if stated != length.toLong then
      throw ScarletFailure.user(
        s"compressed page decoded to $stated bytes, header expects $length",
      )

  /** Drops both arrays. */
  def close(): Unit =
    in = Array.emptyByteArray
    out = Array.emptyByteArray
    inAt = 0
    inEnd = 0
    first = 0
    outAt = 0
    outEnd = 0

  /** Decompresses at least up to index `until` of the output, which is at most its end. */
  def fill(until: Int): Unit =
    if outAt < until then
      quick(math.min(until, outEnd - Slack), inEnd - Slack)
      while outAt < until do one()
      if outAt == outEnd && inAt != inEnd then corrupt("bytes follow the last value")

  private def header(): Long =
    var value = 0L
    var shift = 0
    var more = true
    while more do
      if shift > 28 || inAt >= inEnd then corrupt("its length is not valid")
      val b = in(inAt)
      inAt += 1
      value |= (b & 0x7f).toLong << shift
      shift += 7
      more = b < 0
    value

  /**
   * Whole elements while both positions are before their limits. A copy may write up to 15 bytes
   * past its own end; the next element overwrites them.
   */
  private def quick(outLimit: Int, inLimit: Int): Unit =
    val from = in
    val to = out
    val start = first
    var ip = inAt
    var op = outAt
    var going = true
    while going && op < outLimit && ip < inLimit do
      val tag = from(ip) & 0xff
      if (tag & 3) == 0 then
        val length = (tag >>> 2) + 1
        if length <= 16 then
          copy16(from, ip + 1, to, op)
          ip += 1 + length
          op += length
        else if length <= 60 then
          copy16(from, ip + 1, to, op)
          copy16(from, ip + 17, to, op + 16)
          if length > 32 then
            copy16(from, ip + 33, to, op + 32)
            copy16(from, ip + 49, to, op + 48)
          ip += 1 + length
          op += length
        else going = false
      else
        var length = (tag >>> 2) + 1
        var distance = 0
        if (tag & 3) == 1 then
          length = ((tag >>> 2) & 7) + 4
          distance = ((tag & 0xe0) << 3) | (from(ip + 1) & 0xff)
          ip += 2
        else if (tag & 3) == 2 then
          distance = ((Rle.IntView.get(from, ip): Int) >>> 8) & 0xffff
          ip += 3
        else
          distance = Rle.IntView.get(from, ip + 1): Int
          ip += 5
        val source = op - distance
        if distance <= 0 || source < start then corrupt("a copy starts before the page")
        if distance >= 8 then
          copy16(to, source, to, op)
          var k = 16
          while k < length do
            Rle.LongView.set(to, op + k, Rle.LongView.get(to, source + k): Long)
            k += 8
        else repeat(to, source, op, length)
        op += length
      if !going then
        inAt = ip
        outAt = op
        one()
        ip = inAt
        op = outAt
        going = true
    inAt = ip
    outAt = op

  /** One element with every length checked. */
  private def one(): Unit =
    val tag = next()
    if (tag & 3) == 0 then
      val coded = tag >>> 2
      val length = if coded < 60 then coded.toLong + 1L else number(coded - 59) + 1L
      if length > (inEnd - inAt).toLong || length > (outEnd - outAt).toLong then
        corrupt("a literal is too long")
      System.arraycopy(in, inAt, out, outAt, length.toInt)
      inAt += length.toInt
      outAt += length.toInt
    else
      val short = (tag & 3) == 1
      val length = if short then ((tag >>> 2) & 7) + 4 else (tag >>> 2) + 1
      val distance =
        if short then ((tag & 0xe0) << 3).toLong | next().toLong
        else number(if (tag & 3) == 2 then 2 else 4)
      if distance == 0L || distance > (outAt - first).toLong then
        corrupt("a copy starts before the page")
      if length > outEnd - outAt then corrupt("a copy is too long")
      repeat(out, outAt - distance.toInt, outAt, length)
      outAt += length

  /** A little-endian number of `width` bytes. */
  private def number(width: Int): Long =
    var value = 0L
    var b = 0
    while b < width do
      value |= next().toLong << (8 * b)
      b += 1
    value

  private def next(): Int =
    if inAt >= inEnd then corrupt("it ends early")
    val b = in(inAt) & 0xff
    inAt += 1
    b

@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[parquet] object SnappyPage:

  /** The most one short element reads or writes past its start, with room to spare. */
  private val Slack = 96

  /** The second half is read after the first is written, so a copy may repeat its own start. */
  private def copy16(from: Array[Byte], at: Int, to: Array[Byte], into: Int): Unit =
    Rle.LongView.set(to, into, Rle.LongView.get(from, at): Long)
    Rle.LongView.set(to, into + 8, Rle.LongView.get(from, at + 8): Long)

  /** Byte by byte, because the source may overlap what is written. */
  private def repeat(bytes: Array[Byte], from: Int, to: Int, length: Int): Unit =
    var k = 0
    while k < length do
      bytes(to + k) = bytes(from + k)
      k += 1

  private def corrupt(why: String): Unit =
    throw ScarletFailure.user(s"compressed page payload is corrupt: $why")
