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

  /**
   * Decodes only rows `sel(0 until selCount)` of the next `count` values, each into its own row of
   * `out`, and advances past all `count`. `sel` is increasing. Other rows of `out` are untouched.
   */
  def decodeAt(out: Array[Int], sel: Array[Int], selCount: Int, count: Int): Unit =
    var row = 0
    var next = 0
    while row < count do
      if runRemaining == 0 then nextRun()
      val take = math.min(count - row, runRemaining)
      val end = row + take
      if isRle then
        while next < selCount && sel(next) < end do
          out(sel(next)) = rleValue
          next += 1
      else
        val shift = bpIndex - row
        while next < selCount && sel(next) < end do
          val at = sel(next)
          out(at) = valueAt(shift + at)
          next += 1
        bpIndex += take
      row = end
      runRemaining -= take
      if runRemaining == 0 && !isRle then pos = bpRunEnd

  /** Value `index` of the current bit-packed run. */
  private def valueAt(index: Int): Int =
    val bit = index.toLong * bitWidth
    val byteOff = bpBase + (bit >>> 3).toInt
    val shift = (bit & 7L).toInt
    if byteOff <= bytes.length - 8 then
      val word = Rle.LongView.get(bytes, byteOff): Long
      ((word >>> shift) & mask).toInt
    else readTail(byteOff, shift, mask)

  private def unpackBitPacked(out: Array[Int], dstOffset: Int, take: Int): Unit =
    val w = bitWidth
    if w == 0 then java.util.Arrays.fill(out, dstOffset, dstOffset + take, 0)
    else
      val stop = bpIndex + take
      var idx = bpIndex
      var dst = dstOffset
      while idx < stop && (idx & 7) != 0 do
        out(dst) = valueAt(idx)
        idx += 1
        dst += 1
      // Eight values start on a byte boundary and fill `w` bytes. A group is read whole only when
      // every eight-byte load it makes stays inside the page.
      val from = bpBase + (idx >>> 3) * w
      val fit = bytes.length - 8 - w
      val readable = if from > fit then 0 else (fit - from) / w + 1
      val groups = if w > 28 then 0 else math.min((stop - idx) >>> 3, readable)
      if groups > 0 then
        if w <= 8 then unpackOneWord(out, dst, from, groups)
        else if w <= 14 then unpackTwoWords(out, dst, from, groups)
        else unpackFourWords(out, dst, from, groups)
        idx += groups * 8
        dst += groups * 8
      while idx < stop do
        out(dst) = valueAt(idx)
        idx += 1
        dst += 1

  /** Widths up to 8: one load holds eight values. */
  private def unpackOneWord(out: Array[Int], dstOffset: Int, from: Int, groups: Int): Unit =
    val data = bytes
    val w = bitWidth
    val m = mask.toInt
    var at = from
    var dst = dstOffset
    val end = dstOffset + groups * 8
    while dst < end do
      val word = Rle.LongView.get(data, at): Long
      out(dst) = word.toInt & m
      out(dst + 1) = (word >>> w).toInt & m
      out(dst + 2) = (word >>> (2 * w)).toInt & m
      out(dst + 3) = (word >>> (3 * w)).toInt & m
      out(dst + 4) = (word >>> (4 * w)).toInt & m
      out(dst + 5) = (word >>> (5 * w)).toInt & m
      out(dst + 6) = (word >>> (6 * w)).toInt & m
      out(dst + 7) = (word >>> (7 * w)).toInt & m
      at += w
      dst += 8

  /** Widths up to 14: four values and a half-byte start fit in one load. */
  private def unpackTwoWords(out: Array[Int], dstOffset: Int, from: Int, groups: Int): Unit =
    val data = bytes
    val w = bitWidth
    val m = mask.toInt
    val half = w >>> 1
    val lead = (w & 1) << 2
    var at = from
    var dst = dstOffset
    val end = dstOffset + groups * 8
    while dst < end do
      val low = Rle.LongView.get(data, at): Long
      val high = (Rle.LongView.get(data, at + half): Long) >>> lead
      out(dst) = low.toInt & m
      out(dst + 1) = (low >>> w).toInt & m
      out(dst + 2) = (low >>> (2 * w)).toInt & m
      out(dst + 3) = (low >>> (3 * w)).toInt & m
      out(dst + 4) = high.toInt & m
      out(dst + 5) = (high >>> w).toInt & m
      out(dst + 6) = (high >>> (2 * w)).toInt & m
      out(dst + 7) = (high >>> (3 * w)).toInt & m
      at += w
      dst += 8

  /** Widths up to 28: two values and any bit start fit in one load. */
  private def unpackFourWords(out: Array[Int], dstOffset: Int, from: Int, groups: Int): Unit =
    val data = bytes
    val w = bitWidth
    val m = mask.toInt
    val off1 = (2 * w) >>> 3
    val off2 = (4 * w) >>> 3
    val off3 = (6 * w) >>> 3
    val lead1 = (2 * w) & 7
    val lead2 = (4 * w) & 7
    val lead3 = (6 * w) & 7
    var at = from
    var dst = dstOffset
    val end = dstOffset + groups * 8
    while dst < end do
      val first = Rle.LongView.get(data, at): Long
      val second = (Rle.LongView.get(data, at + off1): Long) >>> lead1
      val third = (Rle.LongView.get(data, at + off2): Long) >>> lead2
      val fourth = (Rle.LongView.get(data, at + off3): Long) >>> lead3
      out(dst) = first.toInt & m
      out(dst + 1) = (first >>> w).toInt & m
      out(dst + 2) = second.toInt & m
      out(dst + 3) = (second >>> w).toInt & m
      out(dst + 4) = third.toInt & m
      out(dst + 5) = (third >>> w).toInt & m
      out(dst + 6) = fourth.toInt & m
      out(dst + 7) = (fourth >>> w).toInt & m
      at += w
      dst += 8

  private def readTail(byteOff: Int, bitShift: Int, m: Long): Int =
    var word = 0L
    var b = 0
    val avail = math.min(8, bytes.length - byteOff)
    while b < avail do
      word |= (bytes(byteOff + b) & 0xffL) << (8 * b)
      b += 1
    ((word >>> bitShift) & m).toInt
end RleCursor
