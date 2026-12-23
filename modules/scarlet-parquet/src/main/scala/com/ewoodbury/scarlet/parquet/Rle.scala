package com.ewoodbury.scarlet.parquet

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
   * Decode `count` values from `bytes` starting at `from`, handing each to `sink`; returns the
   * offset just past the decoded run data.
   */
  def decode(
      bytes: Array[Byte],
      from: Int,
      count: Int,
      bitWidth: Int,
      sink: Int => Unit,
  ): Int =
    var pos = from
    var bitBuffer = 0L
    var bitsAvailable = 0
    var produced = 0
    val widthBytes = (bitWidth + 7) / 8
    val mask = (1L << bitWidth) - 1L
    while produced < count do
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
        val runLength = (header >>> 1).toInt
        var value = 0
        var b = 0
        while b < widthBytes do
          value |= (bytes(pos) & 0xff) << (8 * b)
          pos += 1
          b += 1
        var emitted = 0
        while emitted < runLength && produced + emitted < count do
          sink(value)
          emitted += 1
        produced += runLength
      else
        val groups = (header >>> 1).toInt
        val total = 8 * groups
        var k = 0
        while k < total && produced + k < count do
          while bitsAvailable < bitWidth do
            bitBuffer |= (bytes(pos) & 0xff).toLong << bitsAvailable
            pos += 1
            bitsAvailable += 8
          val value = (bitBuffer & mask).toInt
          bitBuffer >>>= bitWidth
          bitsAvailable -= bitWidth
          sink(value)
          k += 1
        produced += total
    pos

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
    val out = new Array[Int](count)
    var pos = from
    var bitBuffer = 0L
    var bitsAvailable = 0
    var produced = 0
    val widthBytes = (bitWidth + 7) / 8
    val mask = (1L << bitWidth) - 1L
    while produced < count do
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
        val runLength = (header >>> 1).toInt
        var value = 0
        var b = 0
        while b < widthBytes do
          value |= (bytes(pos) & 0xff) << (8 * b)
          pos += 1
          b += 1
        val end = math.min(count, produced + runLength)
        var at = produced
        while at < end do
          out(at) = value
          at += 1
        produced += runLength
      else
        val groups = (header >>> 1).toInt
        val total = 8 * groups
        val end = math.min(count, produced + total)
        var at = produced
        while at < end do
          while bitsAvailable < bitWidth do
            bitBuffer |= (bytes(pos) & 0xff).toLong << bitsAvailable
            pos += 1
            bitsAvailable += 8
          out(at) = (bitBuffer & mask).toInt
          bitBuffer >>>= bitWidth
          bitsAvailable -= bitWidth
          at += 1
        produced += total
    out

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
  private var bitBuffer = 0L
  private var bitsAvailable = 0

  def position: Int = pos

  /** Move the cursor forward without reading. */
  def advance(n: Int): Unit = pos += n

  def byteAt(index: Int): Int = bytes(index) & 0xff

  /** A little-endian value of `width` bytes, raw bits for widths up to 8. */
  def littleEndian(width: Int): Long =
    var value = 0L
    var b = 0
    while b < width do
      value |= (bytes(pos + b) & 0xff).toLong << (8 * b)
      b += 1
    pos += width
    value

  def varInt(): Long =
    var result = 0L
    var shift = 0
    var more = true
    while more do
      val b = bytes(pos) & 0xff
      pos += 1
      result |= (b & 0x7f).toLong << shift
      if (b & 0x80) == 0 then more = false
      else shift += 7
    result

  /** A little-endian value of `bitWidth` bits, at most 8 bytes. */
  def fixedValue(bitWidth: Int): Int =
    var value = 0
    val widthBytes = (bitWidth + 7) / 8
    var b = 0
    while b < widthBytes do
      value |= (bytes(pos) & 0xff) << (8 * b)
      pos += 1
      b += 1
    value

  /** The next `bitWidth` bits, least significant first across byte boundaries. */
  def bits(bitWidth: Int): Int =
    while bitsAvailable < bitWidth do
      bitBuffer |= (bytes(pos) & 0xff).toLong << bitsAvailable
      pos += 1
      bitsAvailable += 8
    val mask = (1L << bitWidth) - 1L
    val value = (bitBuffer & mask).toInt
    bitBuffer >>>= bitWidth
    bitsAvailable -= bitWidth
    value
end Cursor
