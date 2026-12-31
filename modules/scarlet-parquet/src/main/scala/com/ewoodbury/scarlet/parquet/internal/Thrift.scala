package com.ewoodbury.scarlet.parquet.internal

import java.io.ByteArrayOutputStream
import java.nio.charset.StandardCharsets

/**
 * The minimal Thrift compact-protocol codec for Parquet metadata: varints, zigzag integers,
 * binary, lists, and structs with the field-header delta scheme. Compact type codes: 1/2 boolean
 * true/false (no value byte), 3 byte, 4 i16, 5 i32, 6 i64, 7 double, 8 binary, 9 list, 10 set, 11
 * map, 12 struct; a field header of zero ends a struct. List and set headers reuse those same
 * numbers for their elements, except booleans, which are one i8 byte.
 *
 * The reader skips unknown fields by type, so a file written with newer field numbers still reads.
 * The mutable state is the write buffer, the read cursor, and each struct's last field id for the
 * delta scheme.
 */
private[parquet] object Thrift:
  final val BooleanTrue: Int = 1
  final val BooleanFalse: Int = 2
  final val ByteType: Int = 3
  final val I16: Int = 4
  final val I32: Int = 5
  final val I64: Int = 6
  final val DoubleType: Int = 7
  final val Binary: Int = 8
  final val ListType: Int = 9
  final val SetType: Int = 10
  final val MapType: Int = 11
  final val StructType: Int = 12

  // List and set headers reuse the field type numbers above: every thrift implementation and
  // DuckDB emit them that way, and Parquet readers accept them. One difference: a boolean element
  // is one i8 byte, not a header-only type.

  def zigZag(value: Long): Long = (value << 1) ^ (value >> 63)

  def unZigZag(value: Long): Long = (value >>> 1) ^ -(value & 1)

  /**
   * One unsigned varint. A zero value is a single zero byte, the same encoding the writers share.
   */
  @scala.annotation.tailrec
  def writeUnsignedVarInt(out: ByteArrayOutputStream, value: Long): Unit =
    val piece = (value & 0x7f).toInt
    val rest = value >>> 7
    if rest == 0L then out.write(piece)
    else
      out.write(piece | 0x80)
      writeUnsignedVarInt(out, rest)

/**
 * Writes one struct's worth of compact-protocol bytes. Field ids must be written in increasing
 * order within a struct, the way the Parquet metadata writers do; each `field` call emits the
 * delta header.
 */
@SuppressWarnings(
  Array("org.wartremover.warts.Var", "org.wartremover.warts.MutableDataStructures"),
)
private[parquet] final class ThriftStruct(out: ByteArrayOutputStream):
  private var lastId = 0

  def intField(id: Int, value: Long): Unit =
    header(id, Thrift.I32)
    varInt(Thrift.zigZag(value))

  def longField(id: Int, value: Long): Unit =
    header(id, Thrift.I64)
    varInt(Thrift.zigZag(value))

  def boolField(id: Int, value: Boolean): Unit =
    header(id, if value then Thrift.BooleanTrue else Thrift.BooleanFalse)

  def binaryField(id: Int, bytes: Array[Byte]): Unit =
    header(id, Thrift.Binary)
    varInt(bytes.length.toLong)
    out.write(bytes)

  def textField(id: Int, text: String): Unit =
    binaryField(id, text.getBytes(StandardCharsets.UTF_8))

  /** A list header; follow with `size` elements of the element kind. */
  def listHeader(id: Int, size: Int, elementKind: Int): Unit =
    header(id, Thrift.ListType)
    if size < 15 then out.write((size << 4) | elementKind)
    else
      out.write((0x0f << 4) | elementKind)
      varInt(size.toLong)

  def intElement(value: Long): Unit = varInt(Thrift.zigZag(value))

  /** One binary list element: a varint length, then the bytes. */
  def binaryElement(bytes: Array[Byte]): Unit =
    varInt(bytes.length.toLong)
    out.write(bytes)

  /** One boolean list element: a single byte, not a header-only type. */
  def byteElement(value: Int): Unit = out.write(value & 0xff)

  def stringElement(text: String): Unit =
    val bytes = text.getBytes(StandardCharsets.UTF_8)
    varInt(bytes.length.toLong)
    out.write(bytes)

  /** A nested struct field; `body` writes its fields and ends it. */
  def structField(id: Int)(body: ThriftStruct => Unit): Unit =
    header(id, Thrift.StructType)
    val nested = ThriftStruct(out)
    body(nested)
    nested.stop()

  /** One list element that is a struct: no field header, just the struct body. */
  def listStruct(body: ThriftStruct => Unit): Unit =
    val nested = ThriftStruct(out)
    body(nested)
    nested.stop()

  /**
   * A union field: the field's own header comes first (e.g. SchemaElement's field 10), then the
   * compact protocol's union rule — because a struct's field deltas restart at zero, the member id
   * sits in the next header's high nibble — then the member's value struct, which ends at its own
   * stop, and finally the union pseudo-struct's stop. DuckDB's metadata bytes confirm the layout.
   */
  def unionField(fieldId: Int, member: Int)(body: ThriftStruct => Unit): Unit =
    header(fieldId, Thrift.StructType)
    out.write((member << 4) | Thrift.StructType)
    lastId = fieldId
    val nested = ThriftStruct(out)
    body(nested)
    nested.stop()
    out.write(0)

  def stop(): Unit = out.write(0)

  /** The struct's serialized bytes so far. */
  def bytes: Array[Byte] = out.toByteArray

  private def header(id: Int, kind: Int): Unit =
    val delta = id - lastId
    if delta > 0 && delta <= 15 then out.write((delta << 4) | kind)
    else
      out.write(kind)
      varInt(Thrift.zigZag(id.toLong))
    lastId = id

  private def varInt(value: Long): Unit = Thrift.writeUnsignedVarInt(out, value)

/**
 * Reads compact-protocol structs from one byte array. `fieldHeader` returns the next field's
 * header byte (zero at the struct's end); the caller turns it into a field id and reads or skips
 * the value immediately, which is the only order the protocol allows.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[parquet] final class ThriftReader(val bytes: Array[Byte]):
  private var pos = 0
  private var lastId = 0

  def position: Int = pos

  /** The struct's last field id, so a nested struct can restore it when it ends. */
  def lastFieldId: Int = lastId

  def restoreFieldId(value: Int): Unit = lastId = value

  /** Resets the struct field-id delta state; call before parsing each struct. */
  def beginStruct(): Unit = lastId = 0

  /**
   * One struct, from the next byte through its stop byte. `body` sees each field's raw header and
   * must read or skip that field before it returns. The stop byte is not passed.
   */
  inline def eachField(inline body: Int => Unit): Unit =
    beginStruct()
    var done = false
    while !done do
      val header = fieldHeader()
      if header == 0 then done = true
      else body(header)

  def fieldHeader(): Int =
    val b = bytes(pos) & 0xff
    pos += 1
    b

  def fieldId(headerByte: Int): Int =
    val delta = (headerByte >>> 4) & 0x0f
    if delta != 0 then
      lastId += delta
      lastId
    else
      val id = Thrift.unZigZag(varInt()).toInt
      lastId = id
      id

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

  def zigZagInt(): Int = Thrift.unZigZag(varInt()).toInt

  def zigZagLong(): Long = Thrift.unZigZag(varInt())

  /** The compact type nibble of the next byte, without consuming it. */
  def peekKind(): Int = bytes(pos) & 0x0f

  /** A length or count from the file. Each byte or element of it is still to come in `bytes`. */
  private def size(what: String): Int =
    val found = varInt()
    if found < 0L || found > bytes.length - pos then
      throw new IllegalArgumentException(s"a thrift $what of $found is past the end")
    found.toInt

  def binary(): Array[Byte] =
    val length = size("binary length")
    val slice = java.util.Arrays.copyOfRange(bytes, pos, pos + length)
    pos += length
    slice

  /** One raw byte. Boolean list elements are a byte, not a header-only type. */
  def unsignedByte(): Int =
    val value = bytes(pos) & 0xff
    pos += 1
    value

  def text(): String =
    val length = size("text length")
    val result = new String(bytes, pos, length, StandardCharsets.UTF_8)
    pos += length
    result

  def skip(kind: Int): Unit = skipValue(kind, element = false)

  /**
   * Skips one element of a list or set. The element kind reuses the field type numbers; a boolean
   * element is one i8 byte rather than a header-only type.
   */
  def skipElement(kind: Int): Unit = skipValue(kind, element = true)

  /**
   * Skips one field value or list element of `kind`. A boolean field carries no bytes; an element
   * does.
   */
  private def skipValue(kind: Int, element: Boolean): Unit = kind match
    case Thrift.BooleanTrue | Thrift.BooleanFalse => if element then pos += 1
    case Thrift.ByteType => pos += 1
    case Thrift.I16 | Thrift.I32 | Thrift.I64 => val _ = varInt()
    case Thrift.DoubleType => pos += 8
    case Thrift.Binary => val _ = binary()
    case Thrift.ListType | Thrift.SetType => skipList()
    case Thrift.MapType => skipMap()
    case Thrift.StructType => skipStruct()
    case other =>
      val what = if element then "element type" else "type"
      throw new IllegalArgumentException(s"unknown thrift compact $what $other")

  /** A compact list header: the size nibble (or a raw varint past 14) and the element kind. */
  def listHeader(): (Int, Int) =
    val b = fieldHeader()
    require(b != 0, "a Parquet metadata list header is missing")
    val nibble = (b >>> 4) & 0x0f
    val count = if nibble == 15 then size("list size") else nibble
    (count, b & 0x0f)

  private def skipList(): Unit =
    val (size, elementKind) = listHeader()
    (0 until size).foreach { _ => skipElement(elementKind) }

  // Parquet metadata has no maps; the skipper only needs to stay in sync if one appears.
  private def skipMap(): Unit =
    val count = size("map size")
    (0 until count).foreach { _ =>
      val keyKind = bytes(pos) & 0xff
      pos += 1
      skipElement(keyKind)
      val valueKind = bytes(pos) & 0xff
      pos += 1
      skipElement(valueKind)
    }

  private def skipStruct(): Unit =
    val saved = lastId
    eachField { header => skip(header & 0x0f) }
    lastId = saved
end ThriftReader
