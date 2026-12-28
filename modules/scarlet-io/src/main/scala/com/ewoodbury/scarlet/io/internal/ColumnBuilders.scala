package com.ewoodbury.scarlet.io.internal

import scala.reflect.ClassTag

import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{BinaryBytes, ColumnField}

/**
 * One growable output column. The parser appends a value per record while it reads; `input`
 * finalizes the exact-size arrays into the [[com.ewoodbury.scarlet.core.internal.WideInput]] the
 * source builds from. A chunk reader calls `reset` between chunks and reuses the arrays.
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
@SuppressWarnings(
  Array("org.wartremover.warts.MutableDataStructures", "org.wartremover.warts.Var"),
)
private[io] final class Growable[A: ClassTag]:
  private var array = new Array[A](16)
  private var size = 0

  def count: Int = size
  def reset(): Unit = size = 0
  def append(value: A): Unit =
    if size == array.length then array = Array.copyOf(array, array.length * 2)
    array(size) = value
    size += 1
  def exact: Array[A] = if array.length == size then array else Array.copyOf(array, size)

private[io] abstract class ValueBuilder[A: ClassTag](
    val field: ColumnField,
    absent: A,
) extends ColumnBuilder:
  private val values = Growable[A]()
  private val present = Growable[Boolean]()

  final def rows: Int = values.count
  final def reset(): Unit =
    values.reset()
    present.reset()
  final def addAbsent(): Unit =
    values.append(absent)
    present.append(false)
  final def add(value: A): Unit =
    values.append(value)
    present.append(true)
  final def input: WideInput = build(field.name, values.exact, present.exact)

  protected def build(name: String, values: Array[A], present: Array[Boolean]): WideInput

private[io] final class Int32Builder(field: ColumnField) extends ValueBuilder[Int](field, 0):
  protected def build(name: String, values: Array[Int], present: Array[Boolean]): WideInput =
    WideInput.nullableInts(name, values, present)

private[io] final class Int64Builder(field: ColumnField) extends ValueBuilder[Long](field, 0L):
  protected def build(name: String, values: Array[Long], present: Array[Boolean]): WideInput =
    WideInput.nullableLongs(name, values, present)

private[io] final class DateBuilder(field: ColumnField) extends ValueBuilder[Int](field, 0):
  protected def build(name: String, values: Array[Int], present: Array[Boolean]): WideInput =
    WideInput.nullableDates(name, values, present)

private[io] final class TimestampBuilder(field: ColumnField) extends ValueBuilder[Long](field, 0L):
  protected def build(name: String, values: Array[Long], present: Array[Boolean]): WideInput =
    WideInput.nullableTimestamps(name, values, present)

private[io] final class TimeBuilder(field: ColumnField) extends ValueBuilder[Long](field, 0L):
  protected def build(name: String, values: Array[Long], present: Array[Boolean]): WideInput =
    WideInput.nullableTimes(name, values, present)

private[io] final class BinaryBuilder(field: ColumnField)
    extends ValueBuilder[BinaryBytes](field, BinaryBytes.empty):
  protected def build(
      name: String,
      values: Array[BinaryBytes],
      present: Array[Boolean],
  ): WideInput = WideInput.nullableBinaries(name, values, present)

private[io] final class Float64Builder(field: ColumnField)
    extends ValueBuilder[Double](field, 0.0):
  protected def build(name: String, values: Array[Double], present: Array[Boolean]): WideInput =
    WideInput.nullableDoubles(name, values, present)

private[io] final class Float32Builder(field: ColumnField)
    extends ValueBuilder[Float](field, 0.0f):
  protected def build(name: String, values: Array[Float], present: Array[Boolean]): WideInput =
    WideInput.nullableFloats(name, values, present)

private[io] final class BoolBuilder(field: ColumnField)
    extends ValueBuilder[Boolean](field, false):
  protected def build(name: String, values: Array[Boolean], present: Array[Boolean]): WideInput =
    WideInput.nullableBools(name, values, present)

private[io] final class Utf8Builder(field: ColumnField) extends ValueBuilder[String](field, ""):
  protected def build(name: String, values: Array[String], present: Array[Boolean]): WideInput =
    WideInput.nullableStrings(name, values, present)

private[io] final class DecimalBuilder(
    field: ColumnField,
    val precision: Int,
    val scale: Int,
) extends ValueBuilder[Long](field, 0L):
  protected def build(name: String, values: Array[Long], present: Array[Boolean]): WideInput =
    WideInput.nullableDecimals(name, precision, scale, values, present)

private[io] final class UuidBuilder(val field: ColumnField) extends ColumnBuilder:
  private val msbs = Growable[Long]()
  private val lssbs = Growable[Long]()
  private val present = Growable[Boolean]()

  def rows: Int = msbs.count
  def reset(): Unit =
    msbs.reset()
    lssbs.reset()
    present.reset()
  def addAbsent(): Unit = append(0L, 0L, false)
  def add(msb: Long, lsb: Long): Unit = append(msb, lsb, true)
  def input: WideInput =
    WideInput.nullableUuids(field.name, msbs.exact, lssbs.exact, present.exact)

  private def append(msb: Long, lsb: Long, flag: Boolean): Unit =
    msbs.append(msb)
    lssbs.append(lsb)
    present.append(flag)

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
    val projected = Projection.order(schema, projection)
    val fields = schema.toArray
    val paired = projected.map(index => FieldConverter.projected(fields(index)))
    val converters = Array.fill[FieldConverter](schema.size)(SkipConverter)
    projected.zip(paired.map(_._2)).foreach { (index, converter) =>
      converters(index) = converter
    }
    new Prepared(paired.map(_._1).toArray, converters)

/** Shared schema projection resolution for the text readers and the stream source. */
private[io] object Projection:

  def order(
      schema: Vector[ColumnField],
      projection: Option[Vector[String]],
  ): Vector[Int] =
    projection match
      case None => schema.indices.toVector
      case Some(selected) =>
        require(selected.nonEmpty, "a projection needs a column")
        require(selected.distinct.size == selected.size, "projection names must be unique")
        val names = schema.map(_.name)
        selected.map { name =>
          names.indexOf(name) match
            case -1 =>
              throw new IllegalArgumentException(s"projection column '$name' is not in the schema")
            case index => index
        }
