package com.ewoodbury.scarlet.parquet

import scala.collection.mutable.ArrayBuffer

import com.ewoodbury.scarlet.core.{BinaryBytes, ColumnField, ColumnKind, WideInput}

/**
 * One growable column of the file being read: a value slot plus a presence flag per row, copied
 * out as a [[WideInput]] at the end. The buffers grow by doubling while the row groups decode;
 * that is the only mutable state, and the arrays handed to `WideInput` are exact-size copies.
 */
@SuppressWarnings(Array("org.wartremover.warts.MutableDataStructures"))
private[parquet] sealed trait ColumnBuffer:
  def name: String
  def rows: Int
  def addAbsent(): Unit
  def input: WideInput

@SuppressWarnings(Array("org.wartremover.warts.MutableDataStructures"))
private[parquet] final class Int32Buffer(val name: String) extends ColumnBuffer:
  private val values = ArrayBuffer.empty[Int]
  private val present = ArrayBuffer.empty[Boolean]
  def rows: Int = present.size
  def addAbsent(): Unit =
    values += 0
    present += false
  def add(value: Int): Unit =
    values += value
    present += true
  def input: WideInput = WideInput.nullableInts(name, values.toArray, present.toArray)

@SuppressWarnings(Array("org.wartremover.warts.MutableDataStructures"))
private[parquet] final class Int64Buffer(val name: String) extends ColumnBuffer:
  private val values = ArrayBuffer.empty[Long]
  private val present = ArrayBuffer.empty[Boolean]
  def rows: Int = present.size
  def addAbsent(): Unit =
    values += 0L
    present += false
  def add(value: Long): Unit =
    values += value
    present += true
  def input: WideInput = WideInput.nullableLongs(name, values.toArray, present.toArray)

@SuppressWarnings(Array("org.wartremover.warts.MutableDataStructures"))
private[parquet] final class DateBuffer(val name: String) extends ColumnBuffer:
  private val values = ArrayBuffer.empty[Int]
  private val present = ArrayBuffer.empty[Boolean]
  def rows: Int = present.size
  def addAbsent(): Unit =
    values += 0
    present += false
  def add(value: Int): Unit =
    values += value
    present += true
  def input: WideInput = WideInput.nullableDates(name, values.toArray, present.toArray)

/**
 * A TIMESTAMP column. A leaf in milliseconds scales by an exact x1000 on the way in; a value whose
 * x1000 would leave the micros range is a refusal, never a wrap.
 */
@SuppressWarnings(Array("org.wartremover.warts.MutableDataStructures"))
private[parquet] final class TimestampBuffer(val name: String, millis: Boolean)
    extends ColumnBuffer:
  private val values = ArrayBuffer.empty[Long]
  private val present = ArrayBuffer.empty[Boolean]
  def rows: Int = present.size
  def addAbsent(): Unit =
    values += 0L
    present += false
  def add(value: Long): Unit =
    values += (if millis then scaledToMicros(value) else value)
    present += true
  def input: WideInput = WideInput.nullableTimestamps(name, values.toArray, present.toArray)

  private def scaledToMicros(value: Long): Long =
    if value > Long.MaxValue / 1000L || value < Long.MinValue / 1000L then
      throw new IllegalArgumentException(
        s"column '$name' is a TIMESTAMP of $value millis, whose x1000 leaves the micros range",
      )
    else value * 1000L

@SuppressWarnings(Array("org.wartremover.warts.MutableDataStructures"))
private[parquet] final class Float64Buffer(val name: String) extends ColumnBuffer:
  private val values = ArrayBuffer.empty[Double]
  private val present = ArrayBuffer.empty[Boolean]
  def rows: Int = present.size
  def addAbsent(): Unit =
    values += 0.0
    present += false
  def add(value: Double): Unit =
    values += value
    present += true
  def input: WideInput = WideInput.nullableDoubles(name, values.toArray, present.toArray)

@SuppressWarnings(Array("org.wartremover.warts.MutableDataStructures"))
private[parquet] final class Float32Buffer(val name: String) extends ColumnBuffer:
  private val values = ArrayBuffer.empty[Float]
  private val present = ArrayBuffer.empty[Boolean]
  def rows: Int = present.size
  def addAbsent(): Unit =
    values += 0.0f
    present += false
  def add(value: Float): Unit =
    values += value
    present += true
  def input: WideInput = WideInput.nullableFloats(name, values.toArray, present.toArray)

@SuppressWarnings(Array("org.wartremover.warts.MutableDataStructures"))
private[parquet] final class BoolBuffer(val name: String) extends ColumnBuffer:
  private val values = ArrayBuffer.empty[Boolean]
  private val present = ArrayBuffer.empty[Boolean]
  def rows: Int = present.size
  def addAbsent(): Unit =
    values += false
    present += false
  def add(value: Boolean): Unit =
    values += value
    present += true
  def input: WideInput = WideInput.nullableBools(name, values.toArray, present.toArray)

@SuppressWarnings(Array("org.wartremover.warts.MutableDataStructures"))
private[parquet] final class Utf8Buffer(val name: String) extends ColumnBuffer:
  private val values = ArrayBuffer.empty[String]
  private val present = ArrayBuffer.empty[Boolean]
  def rows: Int = present.size
  def addAbsent(): Unit =
    values += ""
    present += false
  def add(value: String): Unit =
    values += value
    present += true
  def input: WideInput = WideInput.nullableStrings(name, values.toArray, present.toArray)

@SuppressWarnings(Array("org.wartremover.warts.MutableDataStructures"))
private[parquet] final class BinaryBuffer(val name: String) extends ColumnBuffer:
  private val values = ArrayBuffer.empty[BinaryBytes]
  private val present = ArrayBuffer.empty[Boolean]
  def rows: Int = present.size
  def addAbsent(): Unit =
    values += BinaryBytes.empty
    present += false
  def add(value: BinaryBytes): Unit =
    values += value
    present += true
  def input: WideInput = WideInput.nullableBinaries(name, values.toArray, present.toArray)

@SuppressWarnings(Array("org.wartremover.warts.MutableDataStructures"))
private[parquet] final class UuidBuffer(val name: String) extends ColumnBuffer:
  private val msbs = ArrayBuffer.empty[Long]
  private val lssbs = ArrayBuffer.empty[Long]
  private val present = ArrayBuffer.empty[Boolean]
  def rows: Int = present.size
  def addAbsent(): Unit =
    msbs += 0L
    lssbs += 0L
    present += false
  def add(msb: Long, lsb: Long): Unit =
    msbs += msb
    lssbs += lsb
    present += true
  def input: WideInput =
    WideInput.nullableUuids(name, msbs.toArray, lssbs.toArray, present.toArray)

@SuppressWarnings(Array("org.wartremover.warts.MutableDataStructures"))
private[parquet] final class DecimalBuffer(
    val name: String,
    val precision: Int,
    val scale: Int,
) extends ColumnBuffer:
  private val values = ArrayBuffer.empty[Long]
  private val present = ArrayBuffer.empty[Boolean]
  def rows: Int = present.size
  def addAbsent(): Unit =
    values += 0L
    present += false
  def add(value: Long): Unit =
    values += value
    present += true
  def input: WideInput =
    WideInput.nullableDecimals(name, precision, scale, values.toArray, present.toArray)

private[parquet] object ColumnBuffer:

  /**
   * The buffer for one declared column, decoded from the file's own leaf: the leaf decides only
   * the TIMESTAMP unit (MILLIS scales by an exact x1000), since `validate` has already matched
   * every other part of the two.
   */
  def of(field: ColumnField, leaf: LeafSchema): ColumnBuffer = field.kind match
    case ColumnKind.Int32 => Int32Buffer(field.name)
    case ColumnKind.Int64 => Int64Buffer(field.name)
    case ColumnKind.Float64 => Float64Buffer(field.name)
    case ColumnKind.Float32 => Float32Buffer(field.name)
    case ColumnKind.Bool => BoolBuffer(field.name)
    case ColumnKind.Utf8 => Utf8Buffer(field.name)
    case ColumnKind.Decimal(precision, scale) => DecimalBuffer(field.name, precision, scale)
    case ColumnKind.Date => DateBuffer(field.name)
    case ColumnKind.Timestamp => TimestampBuffer(field.name, leaf.timestampMillis)
    case ColumnKind.Binary => BinaryBuffer(field.name)
    case ColumnKind.Uuid => UuidBuffer(field.name)
    case ColumnKind.Time =>
      throw new IllegalArgumentException(
        s"column '${field.name}' is a TIME, which this reader does not map",
      )
