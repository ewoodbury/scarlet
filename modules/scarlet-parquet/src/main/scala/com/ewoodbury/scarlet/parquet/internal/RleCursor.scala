package com.ewoodbury.scarlet.parquet.internal

/**
 * Stateful RLE/bit-packed hybrid decoder that decodes or skips values in bounded chunks into a
 * caller-supplied array without allocating per page or per chunk.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[parquet] final class RleCursor:
  private var bytes: Array[Byte] = Array.emptyByteArray
  private var pos: Int = 0
  private var bitWidth: Int = 0
  private var widthBytes: Int = 0
  private var mask: Long = 0L

  private var runRemaining: Int = 0
  private var isRle: Boolean = true
  private var rleValue: Int = 0
  private var bpBase: Int = 0
  private var bpIndex: Int = 0
  private var bpRunEnd: Int = 0

  def reset(data: Array[Byte], from: Int, width: Int): Unit =
    bytes = data
    pos = from
    bitWidth = width
    widthBytes = (width + 7) / 8
    mask = if width >= 64 then -1L else (1L << width) - 1L
    runRemaining = 0
    isRle = true
    rleValue = 0
    bpBase = 0
    bpIndex = 0
    bpRunEnd = 0

  /** Decodes `count` values into `out` starting at `dstOffset`. */
  def decode(out: Array[Int], dstOffset: Int, count: Int): Unit =
    var dst = dstOffset
    var left = count
    while left > 0 do
      if runRemaining == 0 then nextRun()
      val take = math.min(left, runRemaining)
      if isRle then java.util.Arrays.fill(out, dst, dst + take, rleValue)
      else
        unpackBitPacked(out, dst, take)
        bpIndex += take
      dst += take
      left -= take
      runRemaining -= take
      if runRemaining == 0 && !isRle then pos = bpRunEnd

  /** Advances `count` values without writing to any output array. */
  def skip(count: Int): Unit =
    var left = count
    while left > 0 do
      if runRemaining == 0 then nextRun()
      val take = math.min(left, runRemaining)
      if !isRle then bpIndex += take
      left -= take
      runRemaining -= take
      if runRemaining == 0 && !isRle then pos = bpRunEnd

  private def nextRun(): Unit =
    var header = 0L
    var shift = 0
    var more = true
    while more do
      val b = bytes(pos) & 0xff
      pos += 1
      header |= (b & 0x7f).toLong << shift
      if (b & 0x80) == 0 then more = false
      else shift += 7
    if (header & 1L) == 0L then
      isRle = true
      runRemaining = (header >>> 1).toInt
      var value = 0
      var b = 0
      while b < widthBytes do
        value |= (bytes(pos) & 0xff) << (8 * b)
        pos += 1
        b += 1
      rleValue = value
    else
      isRle = false
      val groups = (header >>> 1).toInt
      runRemaining = 8 * groups
      bpBase = pos
      bpIndex = 0
      bpRunEnd = pos + groups * bitWidth

  private def unpackBitPacked(out: Array[Int], dstOffset: Int, take: Int): Unit =
    val w = bitWidth
    if w == 0 then java.util.Arrays.fill(out, dstOffset, dstOffset + take, 0)
    else
      val m = mask
      val base = bpBase
      val limit = bytes.length - 8
      var k = 0
      var idx = bpIndex
      while k < take do
        val bit = idx.toLong * w
        val byteOff = base + (bit >>> 3).toInt
        val bitShift = (bit & 7L).toInt
        if byteOff <= limit then
          val word = Rle.LongView.get(bytes, byteOff): Long
          out(dstOffset + k) = ((word >>> bitShift) & m).toInt
        else out(dstOffset + k) = readTail(byteOff, bitShift, m)
        idx += 1
        k += 1

  private def readTail(byteOff: Int, bitShift: Int, m: Long): Int =
    var word = 0L
    var b = 0
    val avail = math.min(8, bytes.length - byteOff)
    while b < avail do
      word |= (bytes(byteOff + b) & 0xffL) << (8 * b)
      b += 1
    ((word >>> bitShift) & m).toInt
end RleCursor
