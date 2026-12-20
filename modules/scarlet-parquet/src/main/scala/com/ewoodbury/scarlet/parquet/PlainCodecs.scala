package com.ewoodbury.scarlet.parquet

import java.io.ByteArrayOutputStream
import java.nio.charset.StandardCharsets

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

  def int32(out: ByteArrayOutputStream, values: Array[Int]): Unit =
    values.foreach { value =>
      out.write(value & 0xff)
      out.write((value >>> 8) & 0xff)
      out.write((value >>> 16) & 0xff)
      out.write((value >>> 24) & 0xff)
    }

  def int64(out: ByteArrayOutputStream, values: Array[Long]): Unit =
    values.foreach { value =>
      var b = 0
      while b < 8 do
        out.write(((value >>> (8 * b)) & 0xff).toInt)
        b += 1
    }

  def double(out: ByteArrayOutputStream, values: Array[Double]): Unit =
    values.foreach { value =>
      val bits = java.lang.Double.doubleToLongBits(value)
      var b = 0
      while b < 8 do
        out.write(((bits >>> (8 * b)) & 0xff).toInt)
        b += 1
    }

  def float(out: ByteArrayOutputStream, values: Array[Float]): Unit =
    values.foreach { value =>
      val bits = java.lang.Float.floatToIntBits(value)
      out.write(bits & 0xff)
      out.write((bits >>> 8) & 0xff)
      out.write((bits >>> 16) & 0xff)
      out.write((bits >>> 24) & 0xff)
    }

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
  def statInt32(value: Int): Array[Byte] =
    val out = ByteArrayOutputStream()
    int32(out, Array(value))
    out.toByteArray

  def statInt64(value: Long): Array[Byte] =
    val out = ByteArrayOutputStream()
    int64(out, Array(value))
    out.toByteArray

  def statDouble(value: Double): Array[Byte] =
    val out = ByteArrayOutputStream()
    double(out, Array(value))
    out.toByteArray

  def statFloat(value: Float): Array[Byte] =
    val out = ByteArrayOutputStream()
    float(out, Array(value))
    out.toByteArray

  def statBool(value: Boolean): Array[Byte] =
    val out = ByteArrayOutputStream()
    bool(out, Array(value))
    out.toByteArray

  def statText(text: String): Array[Byte] = text.getBytes(StandardCharsets.UTF_8)

  // ----- decoding (reader side) -----

  def readInt32(cursor: Cursor, count: Int, sink: Int => Unit): Unit =
    (0 until count).foreach { _ => sink(cursor.littleEndian(4).toInt) }

  def readInt64(cursor: Cursor, count: Int, sink: Long => Unit): Unit =
    (0 until count).foreach { _ => sink(cursor.littleEndian(8)) }

  def readDouble(cursor: Cursor, count: Int, sink: Double => Unit): Unit =
    (0 until count).foreach { _ =>
      sink(java.lang.Double.longBitsToDouble(cursor.littleEndian(8)))
    }

  def readFloat(cursor: Cursor, count: Int, sink: Float => Unit): Unit =
    (0 until count).foreach { _ =>
      sink(java.lang.Float.intBitsToFloat(cursor.littleEndian(4).toInt))
    }

  def readBool(cursor: Cursor, count: Int, sink: Boolean => Unit): Unit =
    (0 until count).foreach { i =>
      val b = cursor.byteAt(cursor.position + (i >>> 3))
      sink(((b >>> (i & 7)) & 1) == 1)
    }
    cursor.advance((count + 7) / 8)

  def readByteArray(cursor: Cursor, count: Int, sink: Array[Byte] => Unit): Unit =
    (0 until count).foreach { _ =>
      val length = cursor.littleEndian(4).toInt
      val value =
        java.util.Arrays.copyOfRange(cursor.bytes, cursor.position, cursor.position + length)
      cursor.advance(length)
      sink(value)
    }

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
    (0 until count).foreach { _ => sink(readFixedLong(cursor, byteLength)) }

  def readFixedBytes(cursor: Cursor, byteLength: Int): Array[Byte] =
    val value =
      java.util.Arrays.copyOfRange(cursor.bytes, cursor.position, cursor.position + byteLength)
    cursor.advance(byteLength)
    value
