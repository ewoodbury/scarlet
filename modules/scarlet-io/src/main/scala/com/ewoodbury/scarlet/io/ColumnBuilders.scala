package com.ewoodbury.scarlet.io

import scala.collection.mutable.ArrayBuffer

import com.ewoodbury.scarlet.core.{BinaryBytes, ColumnField, WideInput}

/**
 * One growable output column. The parser appends a value per record while it reads; `input`
 * finalizes the exact-size arrays into the [[com.ewoodbury.scarlet.core.WideInput]] the source
 * builds from. A chunk reader calls `reset` between chunks and reuses the arrays.
 *
 * The builders hold one array of values and one of presence bits per column, grown by doubling, so
 * a read holds the file's columns plus one field buffer — never a per-row object.
 */
private[io] trait ColumnBuilder:
  def field: ColumnField
  def rows: Int
  def reset(): Unit
  def addAbsent(): Unit
  def input: WideInput

// The builders grow by doubling while the parse appends; see the file scaladoc for why.
@SuppressWarnings(Array("org.wartremover.warts.MutableDataStructures"))
private[io] final class Int32Builder(
    val field: ColumnField,
) extends ColumnBuilder:
  private val values = ArrayBuffer.empty[Int]
  private val present = ArrayBuffer.empty[Boolean]

  def rows: Int = present.size
  def reset(): Unit =
    values.clear()
    present.clear()
  def addAbsent(): Unit =
    values += 0
    present += false
  def add(value: Int): Unit =
    values += value
    present += true
  def input: WideInput =
    WideInput.nullableInts(field.name, values.toArray, present.toArray)

@SuppressWarnings(Array("org.wartremover.warts.MutableDataStructures"))
private[io] final class Int64Builder(
    val field: ColumnField,
) extends ColumnBuilder:
  private val values = ArrayBuffer.empty[Long]
  private val present = ArrayBuffer.empty[Boolean]

  def rows: Int = present.size
  def reset(): Unit =
    values.clear()
    present.clear()
  def addAbsent(): Unit =
    values += 0L
    present += false
  def add(value: Long): Unit =
    values += value
    present += true
  def input: WideInput =
    WideInput.nullableLongs(field.name, values.toArray, present.toArray)

@SuppressWarnings(Array("org.wartremover.warts.MutableDataStructures"))
private[io] final class DateBuilder(
    val field: ColumnField,
) extends ColumnBuilder:
  private val values = ArrayBuffer.empty[Int]
  private val present = ArrayBuffer.empty[Boolean]

  def rows: Int = present.size
  def reset(): Unit =
    values.clear()
    present.clear()
  def addAbsent(): Unit =
    values += 0
    present += false
  def add(value: Int): Unit =
    values += value
    present += true
  def input: WideInput =
    WideInput.nullableDates(field.name, values.toArray, present.toArray)

@SuppressWarnings(Array("org.wartremover.warts.MutableDataStructures"))
private[io] final class TimestampBuilder(
    val field: ColumnField,
) extends ColumnBuilder:
  private val values = ArrayBuffer.empty[Long]
  private val present = ArrayBuffer.empty[Boolean]

  def rows: Int = present.size
  def reset(): Unit =
    values.clear()
    present.clear()
  def addAbsent(): Unit =
    values += 0L
    present += false
  def add(value: Long): Unit =
    values += value
    present += true
  def input: WideInput =
    WideInput.nullableTimestamps(field.name, values.toArray, present.toArray)

// A text scanner appends one value per field until the batch closes.
@SuppressWarnings(Array("org.wartremover.warts.MutableDataStructures"))
private[io] final class TimeBuilder(
    val field: ColumnField,
) extends ColumnBuilder:
  private val values = ArrayBuffer.empty[Long]
  private val present = ArrayBuffer.empty[Boolean]

  def rows: Int = present.size
  def reset(): Unit =
    values.clear()
    present.clear()
  def addAbsent(): Unit =
    values += 0L
    present += false
  def add(value: Long): Unit =
    values += value
    present += true
  def input: WideInput =
    WideInput.nullableTimes(field.name, values.toArray, present.toArray)

// A text scanner appends one value per field until the batch closes.
@SuppressWarnings(Array("org.wartremover.warts.MutableDataStructures"))
private[io] final class BinaryBuilder(
    val field: ColumnField,
) extends ColumnBuilder:
  private val values = ArrayBuffer.empty[BinaryBytes]
  private val present = ArrayBuffer.empty[Boolean]

  def rows: Int = present.size
  def reset(): Unit =
    values.clear()
    present.clear()
  def addAbsent(): Unit =
    values += BinaryBytes.empty
    present += false
  def add(value: BinaryBytes): Unit =
    values += value
    present += true
  def input: WideInput =
    WideInput.nullableBinaries(field.name, values.toArray, present.toArray)

// A text scanner appends one value per field until the batch closes.
@SuppressWarnings(Array("org.wartremover.warts.MutableDataStructures"))
private[io] final class UuidBuilder(
    val field: ColumnField,
) extends ColumnBuilder:
  private val msbs = ArrayBuffer.empty[Long]
  private val lssbs = ArrayBuffer.empty[Long]
  private val present = ArrayBuffer.empty[Boolean]

  def rows: Int = present.size
  def reset(): Unit =
    msbs.clear()
    lssbs.clear()
    present.clear()
  def addAbsent(): Unit =
    msbs += 0L
    lssbs += 0L
    present += false
  def add(msb: Long, lsb: Long): Unit =
    msbs += msb
    lssbs += lsb
    present += true
  def input: WideInput =
    WideInput.nullableUuids(field.name, msbs.toArray, lssbs.toArray, present.toArray)

@SuppressWarnings(Array("org.wartremover.warts.MutableDataStructures"))
private[io] final class Float64Builder(
    val field: ColumnField,
) extends ColumnBuilder:
  private val values = ArrayBuffer.empty[Double]
  private val present = ArrayBuffer.empty[Boolean]

  def rows: Int = present.size
  def reset(): Unit =
    values.clear()
    present.clear()
  def addAbsent(): Unit =
    values += 0.0
    present += false
  def add(value: Double): Unit =
    values += value
    present += true
  def input: WideInput =
    WideInput.nullableDoubles(field.name, values.toArray, present.toArray)

@SuppressWarnings(Array("org.wartremover.warts.MutableDataStructures"))
private[io] final class Float32Builder(
    val field: ColumnField,
) extends ColumnBuilder:
  private val values = ArrayBuffer.empty[Float]
  private val present = ArrayBuffer.empty[Boolean]

  def rows: Int = present.size
  def reset(): Unit =
    values.clear()
    present.clear()
  def addAbsent(): Unit =
    values += 0.0f
    present += false
  def add(value: Float): Unit =
    values += value
    present += true
  def input: WideInput =
    WideInput.nullableFloats(field.name, values.toArray, present.toArray)

@SuppressWarnings(Array("org.wartremover.warts.MutableDataStructures"))
private[io] final class BoolBuilder(
    val field: ColumnField,
) extends ColumnBuilder:
  private val values = ArrayBuffer.empty[Boolean]
  private val present = ArrayBuffer.empty[Boolean]

  def rows: Int = present.size
  def reset(): Unit =
    values.clear()
    present.clear()
  def addAbsent(): Unit =
    values += false
    present += false
  def add(value: Boolean): Unit =
    values += value
    present += true
  def input: WideInput =
    WideInput.nullableBools(field.name, values.toArray, present.toArray)

@SuppressWarnings(Array("org.wartremover.warts.MutableDataStructures"))
private[io] final class Utf8Builder(
    val field: ColumnField,
) extends ColumnBuilder:
  private val values = ArrayBuffer.empty[String]
  private val present = ArrayBuffer.empty[Boolean]

  def rows: Int = present.size
  def reset(): Unit =
    values.clear()
    present.clear()
  def addAbsent(): Unit =
    values += ""
    present += false
  def add(value: String): Unit =
    values += value
    present += true
  def input: WideInput =
    WideInput.nullableStrings(field.name, values.toArray, present.toArray)

@SuppressWarnings(Array("org.wartremover.warts.MutableDataStructures"))
private[io] final class DecimalBuilder(
    val field: ColumnField,
    val precision: Int,
    val scale: Int,
) extends ColumnBuilder:
  private val values = ArrayBuffer.empty[Long]
  private val present = ArrayBuffer.empty[Boolean]

  def rows: Int = present.size
  def reset(): Unit =
    values.clear()
    present.clear()
  def addAbsent(): Unit =
    values += 0L
    present += false
  def add(value: Long): Unit =
    values += value
    present += true
  def input: WideInput =
    WideInput.nullableDecimals(field.name, precision, scale, values.toArray, present.toArray)

/**
 * The validated read plan: one builder and converter per projected column, in schema order, with a
 * skip converter for the columns the projection drops.
 */
private[io] final class Prepared private (
    val builders: Array[ColumnBuilder],
    val converters: Array[FieldConverter],
)

private[io] object Prepared:

  def of(
      schema: Vector[ColumnField],
      projection: Option[Vector[String]],
      delimiter: Char,
  ): Prepared =
    require(schema.nonEmpty, "a schema needs at least one column")
    val names = schema.map(_.name)
    require(names.distinct.size == names.size, "schema column names must be unique")
    TextCodec.requireCsvDelimiter(delimiter)
    val projected = projection match
      case None => schema.indices.toVector
      case Some(selected) =>
        require(selected.nonEmpty, "a projection needs a column")
        require(selected.distinct.size == selected.size, "projection names must be unique")
        selected.map { name =>
          names.indexOf(name) match
            case -1 =>
              throw new IllegalArgumentException(s"projection column '$name' is not in the schema")
            case index => index
        }
    val fields = schema.toArray
    val paired = projected.map(index => FieldConverter.projected(fields(index)))
    val converters = Array.fill[FieldConverter](schema.size)(SkipConverter)
    projected.zip(paired.map(_._2)).foreach { (index, converter) =>
      converters(index) = converter
    }
    new Prepared(paired.map(_._1).toArray, converters)
