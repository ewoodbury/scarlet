package com.ewoodbury.scarlet.parquet.internal

import java.nio.charset.StandardCharsets

import com.ewoodbury.scarlet.core.BinaryBytes

/**
 * Typed writes into a caller's [[ColumnBuffer]] from dictionary entries and PLAIN fallbacks.
 *
 * Each `add*` helper takes the leaf's physical kind and refuses a buffer of any other kind with
 * the same `where`-prefixed message the reader always gave. [[addFromDictionary]] dispatches one
 * dictionary entry by the leaf's physical type. This is the only home for these writes; page
 * decode code calls them, it does not redefine them.
 */
private[parquet] object ParquetBufferWrites:

  private def mismatch(where: String, buffer: ColumnBuffer, physical: String): Nothing =
    throw new IllegalArgumentException(s"$where: $physical data meets ${buffer.name}'s kind")

  def addInt(where: String, buffer: ColumnBuffer, value: Int): Unit =
    buffer match
      case typed: Int32Buffer => typed.add(value)
      case typed: DecimalBuffer => typed.add(value.toLong)
      case typed: DateBuffer => typed.add(value)
      case _ => mismatch(where, buffer, "INT32")

  def addLong(where: String, buffer: ColumnBuffer, value: Long): Unit =
    buffer match
      case typed: Int64Buffer => typed.add(value)
      case typed: DecimalBuffer => typed.add(value)
      case typed: TimestampBuffer => typed.add(value)
      case typed: TimeBuffer => typed.add(value)
      case _ => mismatch(where, buffer, "INT64")

  def addDouble(where: String, buffer: ColumnBuffer, value: Double): Unit = buffer match
    case typed: Float64Buffer => typed.add(value)
    case _ => mismatch(where, buffer, "DOUBLE")

  def addFloat(where: String, buffer: ColumnBuffer, value: Float): Unit = buffer match
    case typed: Float32Buffer => typed.add(value)
    case _ => mismatch(where, buffer, "FLOAT")

  def addBool(where: String, buffer: ColumnBuffer, value: Boolean): Unit = buffer match
    case typed: BoolBuffer => typed.add(value)
    case _ => mismatch(where, buffer, "BOOLEAN")

  def addText(where: String, buffer: ColumnBuffer, value: String): Unit = buffer match
    case typed: Utf8Buffer => typed.add(value)
    case _ => mismatch(where, buffer, "BYTE_ARRAY")

  def addBinary(where: String, buffer: ColumnBuffer, value: BinaryBytes): Unit =
    buffer match
      case typed: BinaryBuffer => typed.add(value)
      case _ => mismatch(where, buffer, "BYTE_ARRAY")

  def addUuid(where: String, buffer: ColumnBuffer, msb: Long, lsb: Long): Unit =
    buffer match
      case typed: UuidBuffer => typed.add(msb, lsb)
      case _ => mismatch(where, buffer, "FIXED")

  def addFromDictionary(
      where: String,
      leaf: LeafSchema,
      buffer: ColumnBuffer,
      dict: Dictionary,
      index: Int,
  ): Unit =
    (leaf.physical, dict) match
      case (ParquetFormat.TypeInt32, Dictionary.Ints(values, _)) =>
        buffer match
          case typed: TimeBuffer => typed.add(values(index))
          case _ => addInt(where, buffer, values(index).toInt)
      case (ParquetFormat.TypeInt64, Dictionary.Ints(values, _)) =>
        addLong(where, buffer, values(index))
      case (ParquetFormat.TypeDouble, Dictionary.Doubles(values)) =>
        addDouble(where, buffer, values(index))
      case (ParquetFormat.TypeFloat, Dictionary.Floats(values)) =>
        addFloat(where, buffer, values(index))
      case (ParquetFormat.TypeBoolean, Dictionary.Bools(values)) =>
        addBool(where, buffer, values(index))
      case (ParquetFormat.TypeByteArray, Dictionary.Strings(entries)) =>
        buffer match
          case typed: Utf8Buffer => typed.addFromDictionary(entries.all, index)
          case _ =>
            throw new IllegalArgumentException(
              s"$where: the dictionary kind does not match the leaf's physical type",
            )
      case (ParquetFormat.TypeByteArray, Dictionary.Texts(values)) =>
        buffer match
          case _: BinaryBuffer => addBinary(where, buffer, BinaryBytes(values(index)))
          case typed: Utf8Buffer => typed.add(new String(values(index), StandardCharsets.UTF_8))
          case _ =>
            throw new IllegalArgumentException(
              s"$where: the dictionary kind does not match the leaf's physical type",
            )
      case (ParquetFormat.TypeFixed, Dictionary.Wides(highs, lows)) =>
        buffer match
          case typed: WideDecimalBuffer => typed.add(highs(index), lows(index))
          case _ =>
            throw new IllegalArgumentException(
              s"$where: the dictionary kind does not match the leaf's physical type",
            )
      case (ParquetFormat.TypeFixed, Dictionary.Ints(values, _)) =>
        addLong(where, buffer, values(index))
      case (ParquetFormat.TypeFixed, Dictionary.Uuids(msbs, lssbs)) =>
        addUuid(where, buffer, msbs(index), lssbs(index))
      case _ =>
        throw new IllegalArgumentException(
          s"$where: the dictionary kind does not match the leaf's physical type",
        )

  /** The big-endian 64-bit value of the eight bytes of `bytes` from `from`. */
  def bigEndian(bytes: Array[Byte], from: Int): Long =
    bytes.slice(from, from + 8).foldLeft(0L)((acc, b) => (acc << 8) | (b.toLong & 0xff))
