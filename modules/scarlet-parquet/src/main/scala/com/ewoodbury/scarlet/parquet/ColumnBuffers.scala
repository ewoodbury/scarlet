package com.ewoodbury.scarlet.parquet

import scala.collection.mutable.ArrayBuffer
import scala.reflect.ClassTag

import com.ewoodbury.scarlet.core.{BinaryBytes, ColumnField, ColumnKind, WideInput}

/**
 * One growable column of the file being read: a value slot plus a presence flag per row, copied
 * out as a [[WideInput]] at the end. The buffers grow by doubling while the row groups decode;
 * that is the only mutable state, and the arrays handed to `WideInput` are exact-size copies.
 */
private[parquet] trait ColumnBuffer:
  def name: String
  def rows: Int
  def addAbsent(): Unit
  def input: WideInput

  /** The column compacted to `rows` (the first `count` entries), in that order. */
  def select(rows: Array[Int], count: Int): WideInput

@SuppressWarnings(Array("org.wartremover.warts.MutableDataStructures"))
private[parquet] abstract class ValueBuffer[A: ClassTag](
    val name: String,
    absent: A,
) extends ColumnBuffer:
  private val values = ArrayBuffer.empty[A]
  private val present = ArrayBuffer.empty[Boolean]

  final def rows: Int = present.size
  final def addAbsent(): Unit =
    values += absent
    present += false
  def add(value: A): Unit =
    values += value
    present += true
  final def input: WideInput = build(values.toArray, present.toArray)

  final def select(rows: Array[Int], count: Int): WideInput =
    val sourceValues = values.toArray
    val sourcePresent = present.toArray
    val selectedValues = Array.tabulate[A](count) { index =>
      val row = rows(index)
      if sourcePresent(row) then sourceValues(row) else absent
    }
    val selectedPresent = Array.tabulate(count)(index => sourcePresent(rows(index)))
    build(selectedValues, selectedPresent)

  protected def build(values: Array[A], present: Array[Boolean]): WideInput

private[parquet] final class Int32Buffer(name: String) extends ValueBuffer[Int](name, 0):
  protected def build(values: Array[Int], present: Array[Boolean]): WideInput =
    WideInput.nullableInts(name, values, present)

private[parquet] final class Int64Buffer(name: String) extends ValueBuffer[Long](name, 0L):
  protected def build(values: Array[Long], present: Array[Boolean]): WideInput =
    WideInput.nullableLongs(name, values, present)

private[parquet] final class DateBuffer(name: String) extends ValueBuffer[Int](name, 0):
  protected def build(values: Array[Int], present: Array[Boolean]): WideInput =
    WideInput.nullableDates(name, values, present)

/**
 * A TIMESTAMP column. A leaf in milliseconds scales by an exact x1000 on the way in; a value whose
 * x1000 would leave the micros range is a refusal, never a wrap.
 */
private[parquet] final class TimestampBuffer(name: String, millis: Boolean)
    extends ValueBuffer[Long](name, 0L):
  override def add(value: Long): Unit =
    super.add(if millis then scaledToMicros(value) else value)

  protected def build(values: Array[Long], present: Array[Boolean]): WideInput =
    WideInput.nullableTimestamps(name, values, present)

  private def scaledToMicros(value: Long): Long =
    if value > Long.MaxValue / 1000L || value < Long.MinValue / 1000L then
      throw new IllegalArgumentException(
        s"column '$name' is a TIMESTAMP of $value millis, whose x1000 leaves the micros range",
      )
    else value * 1000L

private[parquet] final class Float64Buffer(name: String) extends ValueBuffer[Double](name, 0.0):
  protected def build(values: Array[Double], present: Array[Boolean]): WideInput =
    WideInput.nullableDoubles(name, values, present)

private[parquet] final class Float32Buffer(name: String) extends ValueBuffer[Float](name, 0.0f):
  protected def build(values: Array[Float], present: Array[Boolean]): WideInput =
    WideInput.nullableFloats(name, values, present)

private[parquet] final class BoolBuffer(name: String) extends ValueBuffer[Boolean](name, false):
  protected def build(values: Array[Boolean], present: Array[Boolean]): WideInput =
    WideInput.nullableBools(name, values, present)

private[parquet] final class Utf8Buffer(name: String) extends ValueBuffer[String](name, ""):
  protected def build(values: Array[String], present: Array[Boolean]): WideInput =
    WideInput.nullableStrings(name, values, present)

private[parquet] final class BinaryBuffer(name: String)
    extends ValueBuffer[BinaryBytes](name, BinaryBytes.empty):
  protected def build(values: Array[BinaryBytes], present: Array[Boolean]): WideInput =
    WideInput.nullableBinaries(name, values, present)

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

  def select(rows: Array[Int], count: Int): WideInput =
    val sourceMsbs = msbs.toArray
    val sourceLssbs = lssbs.toArray
    val sourcePresent = present.toArray
    val selectedMsbs = Array.tabulate(count) { index =>
      val row = rows(index)
      if sourcePresent(row) then sourceMsbs(row) else 0L
    }
    val selectedLssbs = Array.tabulate(count) { index =>
      val row = rows(index)
      if sourcePresent(row) then sourceLssbs(row) else 0L
    }
    val selectedPresent = Array.tabulate(count)(index => sourcePresent(rows(index)))
    WideInput.nullableUuids(name, selectedMsbs, selectedLssbs, selectedPresent)

private[parquet] final class DecimalBuffer(
    name: String,
    precision: Int,
    scale: Int,
) extends ValueBuffer[Long](name, 0L):
  protected def build(values: Array[Long], present: Array[Boolean]): WideInput =
    WideInput.nullableDecimals(name, precision, scale, values, present)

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
