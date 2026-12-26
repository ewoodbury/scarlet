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
        val emit = math.min(runLength, count - produced)
        java.util.Arrays.fill(out, produced, produced + emit, value)
        produced += runLength
      else
        val groups = (header >>> 1).toInt
        val total = 8 * groups
        val emit = math.min(total, count - produced)
        if bitWidth == 0 then
          java.util.Arrays.fill(out, produced, produced + emit, 0)
          produced += total
        else if bitWidth == 16 then
          var k = 0
          while k < emit do
            out(produced + k) = (bytes(pos) & 0xff) | ((bytes(pos + 1) & 0xff) << 8)
            pos += 2
            k += 1
          produced += total
        else if bitWidth == 1 || bitWidth == 2 || bitWidth == 4 || bitWidth == 8 then
          // One group is `bitWidth` bytes holding eight values, least significant first.
          val limit = produced + emit
          var g = 0
          while g < groups do
            var packed = 0L
            var b = 0
            while b < bitWidth do
              packed |= (bytes(pos) & 0xff).toLong << (8 * b)
              pos += 1
              b += 1
            var v = 0
            while v < 8 && produced + g * 8 + v < limit do
              out(produced + g * 8 + v) = ((packed >>> (v * bitWidth)) & mask).toInt
              v += 1
            g += 1
          produced += total
        else
          val runEnd = pos + groups * bitWidth
          var bitBuffer = 0L
          var bitsAvailable = 0
          var k = 0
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
    val start = pos
    if width == 8 then
      pos = start + 8
      (bytes(start) & 0xff).toLong |
        ((bytes(start + 1) & 0xff).toLong << 8) |
        ((bytes(start + 2) & 0xff).toLong << 16) |
        ((bytes(start + 3) & 0xff).toLong << 24) |
        ((bytes(start + 4) & 0xff).toLong << 32) |
        ((bytes(start + 5) & 0xff).toLong << 40) |
        ((bytes(start + 6) & 0xff).toLong << 48) |
        ((bytes(start + 7) & 0xff).toLong << 56)
    else if width == 4 then
      pos = start + 4
      (bytes(start) & 0xff).toLong |
        ((bytes(start + 1) & 0xff).toLong << 8) |
        ((bytes(start + 2) & 0xff).toLong << 16) |
        ((bytes(start + 3) & 0xff).toLong << 24)
    else
      var value = 0L
      var b = 0
      while b < width do
        value |= (bytes(start + b) & 0xff).toLong << (8 * b)
        b += 1
      pos = start + width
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
  def fixedValue(bitWidth: Int): Int = littleEndian((bitWidth + 7) / 8).toInt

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
