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

  def readInt32(cursor: Cursor, count: Int, sink: Int => Unit): Unit =
    val bytes = cursor.bytes
    var pos = cursor.position
    var i = 0
    while i < count do
      sink(
        (bytes(pos) & 0xff) |
          ((bytes(pos + 1) & 0xff) << 8) |
          ((bytes(pos + 2) & 0xff) << 16) |
          ((bytes(pos + 3) & 0xff) << 24),
      )
      pos += 4
      i += 1
    cursor.advance(4 * count)

  def readInt64(cursor: Cursor, count: Int, sink: Long => Unit): Unit =
    val bytes = cursor.bytes
    var pos = cursor.position
    var i = 0
    while i < count do
      sink(
        (bytes(pos) & 0xff).toLong |
          ((bytes(pos + 1) & 0xff).toLong << 8) |
          ((bytes(pos + 2) & 0xff).toLong << 16) |
          ((bytes(pos + 3) & 0xff).toLong << 24) |
          ((bytes(pos + 4) & 0xff).toLong << 32) |
          ((bytes(pos + 5) & 0xff).toLong << 40) |
          ((bytes(pos + 6) & 0xff).toLong << 48) |
          ((bytes(pos + 7) & 0xff).toLong << 56),
      )
      pos += 8
      i += 1
    cursor.advance(8 * count)

  def readDouble(cursor: Cursor, count: Int, sink: Double => Unit): Unit =
    val bytes = cursor.bytes
    var pos = cursor.position
    var i = 0
    while i < count do
      val bits =
        (bytes(pos) & 0xff).toLong |
          ((bytes(pos + 1) & 0xff).toLong << 8) |
          ((bytes(pos + 2) & 0xff).toLong << 16) |
          ((bytes(pos + 3) & 0xff).toLong << 24) |
          ((bytes(pos + 4) & 0xff).toLong << 32) |
          ((bytes(pos + 5) & 0xff).toLong << 40) |
          ((bytes(pos + 6) & 0xff).toLong << 48) |
          ((bytes(pos + 7) & 0xff).toLong << 56)
      sink(java.lang.Double.longBitsToDouble(bits))
      pos += 8
      i += 1
    cursor.advance(8 * count)

  def readFloat(cursor: Cursor, count: Int, sink: Float => Unit): Unit =
    val bytes = cursor.bytes
    var pos = cursor.position
    var i = 0
    while i < count do
      sink(
        java.lang.Float.intBitsToFloat(
          (bytes(pos) & 0xff) |
            ((bytes(pos + 1) & 0xff) << 8) |
            ((bytes(pos + 2) & 0xff) << 16) |
            ((bytes(pos + 3) & 0xff) << 24),
        ),
      )
      pos += 4
      i += 1
    cursor.advance(4 * count)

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
    require(byteLength <= 8, s"a FIXED value of $byteLength bytes is outside the long range")
    val bytes = cursor.bytes
    var pos = cursor.position
    val shift = 64 - 8 * byteLength
    var i = 0
    while i < count do
      var value = 0L
      var b = 0
      while b < byteLength do
        value = (value << 8) | (bytes(pos + b) & 0xff).toLong
        b += 1
      pos += byteLength
      sink(if shift > 0 then (value << shift) >> shift else value)
      i += 1
    cursor.advance(byteLength * count)

  def readFixedBytes(cursor: Cursor, byteLength: Int): Array[Byte] =
    val value =
      java.util.Arrays.copyOfRange(cursor.bytes, cursor.position, cursor.position + byteLength)
    cursor.advance(byteLength)
    value
