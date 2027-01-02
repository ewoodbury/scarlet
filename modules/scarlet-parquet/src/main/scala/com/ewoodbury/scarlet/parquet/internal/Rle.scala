package com.ewoodbury.scarlet.parquet.internal

import java.io.ByteArrayOutputStream

/**
 * The RLE/bit-packed hybrid codec Parquet uses for definition levels and dictionary indices: a
 * varint header per run, its least significant bit zero for an RLE run (the run length shifted
 * left, then the value in little-endian bytes of the bit width) and one for a bit-packed run (the
 * group count shifted left, then values packed least-significant-bit first).
 *
 * The writer emits RLE runs only, which is always valid; the reader decodes both run kinds. The
 * mutable state is the output buffer and the decoder's bit accumulator.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[parquet] object Rle:

  /** Encode whole-number values as RLE runs at the given bit width. */
  @SuppressWarnings(Array("org.wartremover.warts.MutableDataStructures"))
  def encode(values: Array[Int], bitWidth: Int): Array[Byte] =
    val out = ByteArrayOutputStream()
    var at = 0
    while at < values.length do
      val value = values(at)
      var runLength = 1
      while at + runLength < values.length && values(at + runLength) == value do runLength += 1
      Thrift.writeUnsignedVarInt(out, runLength.toLong << 1)
      val widthBytes = (bitWidth + 7) / 8
      var b = 0
      while b < widthBytes do
        out.write((value >>> (8 * b)) & 0xff)
        b += 1
      at += runLength
    out.toByteArray

  /**
   * Decode `count` values from `bytes` starting at `from` into a fresh array, without a per-value
   * callback.
   */
  def decodeInts(
      bytes: Array[Byte],
      from: Int,
      count: Int,
      bitWidth: Int,
  ): Array[Int] =
    decodeIntsEnd(bytes, from, count, bitWidth)._1

  /**
   * [[decodeInts]], also giving the offset just past the last run, so a caller that knows the
   * section's length can refuse a run that reads into the next section.
   */
  def decodeIntsEnd(
      bytes: Array[Byte],
      from: Int,
      count: Int,
      bitWidth: Int,
  ): (Array[Int], Int) =
    val out = new Array[Int](count)
    var pos = from
    var produced = 0
    val widthBytes = (bitWidth + 7) / 8
    val mask = (1L << bitWidth) - 1L
    while produced < count do
      val (header, next) = readHeader(bytes, pos)
      pos = next
      if (header & 1L) == 0L then
        val runLength = (header >>> 1).toInt
        if runLength < 0 || runLength > count - produced then
          throw new IndexOutOfBoundsException(
            s"an RLE run claims $runLength values with ${count - produced} left",
          )
        val (value, nextValue) = readRleValue(bytes, pos, widthBytes)
        pos = nextValue
        java.util.Arrays.fill(out, produced, produced + runLength, value)
        produced += runLength
      else
        val groups = (header >>> 1).toInt
        val total = 8 * groups
        // Bit-packed runs pad to whole groups of eight, so a final run may pass `count`.
        val emit = math.min(total, count - produced)
        val runEnd = pos + groups * bitWidth
        var k = 0
        // Whole-word unpack while eight bytes are readable; the byte loop finishes the tail.
        if bitWidth > 0 && bitWidth <= 32 then
          val fast =
            math.min(emit.toLong, ((bytes.length - 8 - pos).toLong * 8L) / bitWidth).toInt
          val base = pos
          while k < fast do
            val bit = k.toLong * bitWidth
            val word = Rle.LongView.get(bytes, base + (bit >>> 3).toInt): Long
            out(produced + k) = ((word >>> (bit & 7L).toInt) & mask).toInt
            k += 1
          k = math.max(0, k & ~7)
          pos = base + (k / 8) * bitWidth
        var bitBuffer = 0L
        var bitsAvailable = 0
        while k < emit do
          if bitsAvailable < bitWidth then
            if bitsAvailable == 0 && pos + 8 <= runEnd then
              bitBuffer = (bytes(pos) & 0xffL) |
                ((bytes(pos + 1) & 0xffL) << 8) |
                ((bytes(pos + 2) & 0xffL) << 16) |
                ((bytes(pos + 3) & 0xffL) << 24) |
                ((bytes(pos + 4) & 0xffL) << 32) |
                ((bytes(pos + 5) & 0xffL) << 40) |
                ((bytes(pos + 6) & 0xffL) << 48) |
                ((bytes(pos + 7) & 0xffL) << 56)
              pos += 8
              bitsAvailable = 64
            else if pos + 4 <= runEnd then
              bitBuffer |=
                ((bytes(pos) & 0xffL) |
                  ((bytes(pos + 1) & 0xffL) << 8) |
                  ((bytes(pos + 2) & 0xffL) << 16) |
                  ((bytes(pos + 3) & 0xffL) << 24)) << bitsAvailable
              pos += 4
              bitsAvailable += 32
            else
              while bitsAvailable < bitWidth do
                bitBuffer |= (bytes(pos) & 0xff).toLong << bitsAvailable
                pos += 1
                bitsAvailable += 8
          out(produced + k) = (bitBuffer & mask).toInt
          bitBuffer >>>= bitWidth
          bitsAvailable -= bitWidth
          k += 1
        pos = runEnd
        produced += total
    (out, pos)

  /** The varint header at `from`, and the offset just past it. */
  private def readHeader(bytes: Array[Byte], from: Int): (Long, Int) =
    var header = 0L
    var shift = 0
    var pos = from
    var more = true
    while more do
      val b = bytes(pos) & 0xff
      pos += 1
      header |= (b & 0x7f).toLong << shift
      if (b & 0x80) == 0 then more = false
      else shift += 7
    (header, pos)

  /** A little-endian RLE-run value of `widthBytes` bytes at `from`, and the offset past it. */
  private def readRleValue(bytes: Array[Byte], from: Int, widthBytes: Int): (Int, Int) =
    var value = 0
    var pos = from
    var b = 0
    while b < widthBytes do
      value |= (bytes(pos) & 0xff) << (8 * b)
      pos += 1
      b += 1
    (value, pos)

  private[parquet] val LongView = java.lang.invoke.MethodHandles.byteArrayViewVarHandle(
    classOf[Array[Long]],
    java.nio.ByteOrder.LITTLE_ENDIAN,
  )

  private[parquet] val IntView = java.lang.invoke.MethodHandles.byteArrayViewVarHandle(
    classOf[Array[Int]],
    java.nio.ByteOrder.LITTLE_ENDIAN,
  )

  /** Whether a width-one section is a single run of ones covering `count` values. */
  def allOnes(bytes: Array[Byte], from: Int, count: Int): Boolean =
    var pos = from
    var header = 0L
    var shift = 0
    while (bytes(pos) & 0x80) != 0 do
      header |= (bytes(pos) & 0x7f).toLong << shift
      shift += 7
      pos += 1
    header |= (bytes(pos) & 0x7f).toLong << shift
    (header & 1L) == 0L && (header >>> 1) == count.toLong && bytes(pos + 1) == 1

  /** The bit width a dictionary of `size` entries needs for its indices. */
  def widthFor(size: Int): Int =
    var width = 0
    var values = size - 1
    while values > 0 do
      width += 1
      values >>>= 1
    math.max(width, 1)

/** A cursor over one byte array for the RLE decoder. */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[parquet] final class Cursor(val bytes: Array[Byte], val start: Int):
  private var pos = start

  def position: Int = pos

  /** Move the cursor forward without reading. */
  def advance(n: Int): Unit = pos += n

  def byteAt(index: Int): Int = bytes(index) & 0xff

  /** A little-endian value of `width` bytes, raw bits for widths up to 8. */
  def littleEndian(width: Int): Long =
    val start = pos
    if width == 8 then
      pos = start + 8
      Rle.LongView.get(bytes, start): Long
    else if width == 4 then
      pos = start + 4
      (Rle.IntView.get(bytes, start): Int).toLong & 0xffffffffL
    else
      var value = 0L
      var b = 0
      while b < width do
        value |= (bytes(start + b) & 0xff).toLong << (8 * b)
        b += 1
      pos = start + width
      value

end Cursor
