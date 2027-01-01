package com.ewoodbury.scarlet.parquet.internal

import java.io.ByteArrayOutputStream

/**
 * PLAIN value encoding and decoding for the physical types this module maps: little-endian
 * INT32/INT64/FLOAT/DOUBLE, bit-packed LSB-first BOOLEAN, length-prefixed BYTE_ARRAY, raw
 * FIXED_LEN_BYTE_ARRAY. FIXED decimal values are two's-complement big-endian. The mutable state is
 * the output buffer.
 */
@SuppressWarnings(
  Array("org.wartremover.warts.Var", "org.wartremover.warts.MutableDataStructures"),
)
private[parquet] object PlainCodecs:

  // ----- bulk decoding -----

  /** `count` little-endian INT64 values at `from`. */
  def longs(bytes: Array[Byte], from: Int, count: Int): Array[Long] =
    val out = new Array[Long](count)
    val _ = littleEndian(bytes, from, count, 8).asLongBuffer().get(out)
    out

  /** `count` little-endian INT32 values at `from`, widened. */
  def widenedInts(bytes: Array[Byte], from: Int, count: Int): Array[Long] =
    val view = littleEndian(bytes, from, count, 4).asIntBuffer()
    val out = new Array[Long](count)
    var at = 0
    while at < count do
      out(at) = view.get(at).toLong
      at += 1
    out

  def doubles(bytes: Array[Byte], from: Int, count: Int): Array[Double] =
    val out = new Array[Double](count)
    val _ = littleEndian(bytes, from, count, 8).asDoubleBuffer().get(out)
    out

  def floats(bytes: Array[Byte], from: Int, count: Int): Array[Float] =
    val out = new Array[Float](count)
    val _ = littleEndian(bytes, from, count, 4).asFloatBuffer().get(out)
    out

  private def littleEndian(
      bytes: Array[Byte],
      from: Int,
      count: Int,
      width: Int,
  ): java.nio.ByteBuffer =
    java.nio.ByteBuffer.wrap(bytes, from, count * width).order(java.nio.ByteOrder.LITTLE_ENDIAN)

  // ----- encoding (writer side) -----

  /** Four little-endian bytes. Page lengths, the footer length, and INT32 values share this. */
  def writeLittleEndianInt(out: ByteArrayOutputStream, value: Int): Unit =
    out.write(value & 0xff)
    out.write((value >>> 8) & 0xff)
    out.write((value >>> 16) & 0xff)
    out.write((value >>> 24) & 0xff)

  /** Eight little-endian bytes. INT64 values and FLOAT64 bit patterns share this. */
  def writeLittleEndianLong(out: ByteArrayOutputStream, value: Long): Unit =
    var b = 0
    while b < 8 do
      out.write(((value >>> (8 * b)) & 0xff).toInt)
      b += 1

  def int32(out: ByteArrayOutputStream, values: Array[Int]): Unit =
    values.foreach(value => writeLittleEndianInt(out, value))

  def int64(out: ByteArrayOutputStream, values: Array[Long]): Unit =
    values.foreach(value => writeLittleEndianLong(out, value))

  def double(out: ByteArrayOutputStream, values: Array[Double]): Unit =
    values.foreach(value => writeLittleEndianLong(out, java.lang.Double.doubleToLongBits(value)))

  def float(out: ByteArrayOutputStream, values: Array[Float]): Unit =
    values.foreach(value => writeLittleEndianInt(out, java.lang.Float.floatToIntBits(value)))

  /** BOOLEAN PLAIN: one bit per value, least significant bit first in each byte. */
  def bool(out: ByteArrayOutputStream, values: Array[Boolean]): Unit =
    var at = 0
    var current = 0
    var bitsInByte = 0
    while at < values.length do
      if values(at) then current |= 1 << bitsInByte
      bitsInByte += 1
      if bitsInByte == 8 then
        out.write(current)
        current = 0
        bitsInByte = 0
      at += 1
    if bitsInByte > 0 then out.write(current)

  def byteArray(out: ByteArrayOutputStream, values: Array[Array[Byte]]): Unit =
    values.foreach { value =>
      int32(out, Array(value.length))
      out.write(value)
    }

  /** A two's-complement big-endian FIXED decimal value. */
  def fixed(out: ByteArrayOutputStream, value: Long, byteLength: Int): Unit =
    var b = 0
    while b < byteLength do
      out.write(((value >>> (8 * (byteLength - 1 - b))) & 0xff).toInt)
      b += 1

  /** One PLAIN statistics bound per physical kind; byte arrays carry no length prefix there. */
  def statInt32(value: Int): Array[Byte] = one(int32, value)

  def statInt64(value: Long): Array[Byte] = one(int64, value)

  private def one[A: scala.reflect.ClassTag](
      write: (ByteArrayOutputStream, Array[A]) => Unit,
      value: A,
  ): Array[Byte] =
    val out = ByteArrayOutputStream()
    write(out, Array(value))
    out.toByteArray

  // ----- decoding (reader side) -----

  private def each[A](
      cursor: Cursor,
      count: Int,
      read: Cursor => A,
      sink: A => Unit,
  ): Unit =
    var i = 0
    while i < count do
      sink(read(cursor))
      i += 1

  def readBool(cursor: Cursor, count: Int, sink: Boolean => Unit): Unit =
    (0 until count).foreach { i =>
      val b = cursor.byteAt(cursor.position + (i >>> 3))
      sink(((b >>> (i & 7)) & 1) == 1)
    }
    cursor.advance((count + 7) / 8)

  def readByteArray(cursor: Cursor, count: Int, sink: Array[Byte] => Unit): Unit =
    var i = 0
    while i < count do
      val length = cursor.littleEndian(4).toInt
      val value =
        java.util.Arrays.copyOfRange(cursor.bytes, cursor.position, cursor.position + length)
      cursor.advance(length)
      sink(value)
      i += 1

  /**
   * A two's-complement big-endian FIXED value of up to 16 bytes as a signed 128-bit pair
   * `(high, low)`; `low` is unsigned in the two's-complement meaning.
   */
  def readFixed128(cursor: Cursor, byteLength: Int): (Long, Long) =
    require(
      byteLength >= 1 && byteLength <= 16,
      s"a FIXED value of $byteLength bytes is outside the 128-bit range",
    )
    val pad = 16 - byteLength
    val sign = if (cursor.byteAt(cursor.position) & 0x80) != 0 then 0xffL else 0L
    var high = 0L
    var low = 0L
    var i = 0
    while i < 16 do
      val b = if i < pad then sign else cursor.byteAt(cursor.position + i - pad).toLong & 0xffL
      if i < 8 then high = (high << 8) | b else low = (low << 8) | b
      i += 1
    cursor.advance(byteLength)
    (high, low)

  /** A two's-complement big-endian FIXED value; refuses anything wider than a long. */
  def readFixedLong(cursor: Cursor, byteLength: Int): Long =
    require(byteLength <= 8, s"a FIXED value of $byteLength bytes is outside the long range")
    var value = 0L
    var b = 0
    while b < byteLength do
      value = (value << 8) | (cursor.byteAt(cursor.position + b)).toLong
      b += 1
    cursor.advance(byteLength)
    // Sign-extend from the actual length.
    val shift = 64 - 8 * byteLength
    if shift > 0 then (value << shift) >> shift else value

  /**
   * `count` two's-complement big-endian FIXED values of `byteLength` bytes each. The caller checks
   * that the page holds enough bytes (and names the column); this decodes them in order.
   */
  def readFixed(cursor: Cursor, byteLength: Int, count: Int, sink: Long => Unit): Unit =
    each(cursor, count, _ => readFixedLong(cursor, byteLength), sink)

  def readFixedBytes(cursor: Cursor, byteLength: Int): Array[Byte] =
    val value =
      java.util.Arrays.copyOfRange(cursor.bytes, cursor.position, cursor.position + byteLength)
    cursor.advance(byteLength)
    value
