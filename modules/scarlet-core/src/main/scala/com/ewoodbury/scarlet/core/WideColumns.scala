package com.ewoodbury.scarlet.core

import java.util.Arrays

import scala.reflect.ClassTag

/**
 * Owned columns of one wide-row partition.
 *
 * Each column is a private copy of the arrays it was built from. A clear presence bit is a null:
 * the value slot is zero, false, or `""`, and readers must not treat it as a value. Project drops,
 * reorders, or renames columns and does not compute. It shares the column buffers.
 */
final class WideColumns private (private val buffers: Vector[WideColumn])
    extends Iterable[WideRow]:
  val fields: Vector[ColumnField] = buffers.map(_.field)
  val length: Int = buffers.headOption.map(_.length).getOrElse(0)

  override def knownSize: Int = length

  /** The columnar engine's encoded batch of this table, once built. */
  @SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.Null"))
  @volatile private[scarlet] var encoded: AnyRef = null

  def iterator: Iterator[WideRow] =
    Iterator.tabulate(length)(row => WideRow(fields, buffers.map(_.cell(row))))

  private[scarlet] def columns: Vector[WideColumn] = buffers

  def rows: Vector[WideRow] = iterator.toVector

  /**
   * Rows from `from` inclusive to `until` exclusive. The slice keeps this schema, including when
   * it is empty.
   */
  override def slice(from: Int, until: Int): WideColumns =
    require(
      from >= 0 && until >= from && until <= length,
      s"slice $from until $until outside length $length",
    )
    val count = until - from
    val indexes = Array.tabulate(count)(offset => from + offset)
    new WideColumns(buffers.map(_.copyRows(indexes, count)))

  /** `spec` is output order. Each pair is a source ordinal and the output name. */
  def project(spec: Vector[(Int, String)]): WideColumns =
    require(spec.nonEmpty, "project needs a column")
    val names = spec.map(_._2)
    require(names.forall(_.nonEmpty), "column name must not be empty")
    require(names.distinct.size == names.size, "column names must be unique")
    val ordinals = spec.map(_._1)
    require(ordinals.distinct.size == ordinals.size, "project ordinals must be unique")
    new WideColumns(spec.map { (ordinal, name) => at(ordinal).renamed(name) })

  private def at(ordinal: Int): WideColumn =
    buffers
      .lift(ordinal)
      .getOrElse(
        throw new IllegalArgumentException(s"column $ordinal outside width ${buffers.size}"),
      )

object WideColumns:

  def apply(inputs: Vector[WideInput]): WideColumns =
    require(inputs.nonEmpty, "a wide row needs at least one column")
    val buffers = inputs.map(_.toColumn)
    val width = buffers.headOption.map(_.length).getOrElse(0)
    buffers.foreach { buffer =>
      require(
        buffer.length == width,
        s"column ${buffer.field.name} has length ${buffer.length}, expected $width",
      )
    }
    val names = buffers.map(_.field.name)
    require(names.distinct.size == names.size, "column names must be unique")
    new WideColumns(buffers)

/** One named input column. Construction copies the arrays. */
sealed trait WideInput:
  def name: String
  def length: Int
  private[scarlet] def toColumn: WideColumn

object WideInput:

  /** A column of `cells` of `field`'s kind; a null cell is absent, any other kind refuses. */
  def ofCells(field: ColumnField, cells: Vector[Cell]): WideInput =
    val present = Array.ofDim[Boolean](cells.length)
    def fill[A: ClassTag](read: Cell => Option[A], empty: A): Array[A] =
      val values = new Array[A](cells.length)
      cells.iterator.zipWithIndex.foreach { (cell, row) =>
        read(cell) match
          case Some(value) =>
            present(row) = true
            values(row) = value
          case None =>
            cell match
              case Cell.Null => values(row) = empty
              case other => refuse(field, other)
      }
      values

    field.kind match
      case ColumnKind.Int32 =>
        WideInput.nullableInts(field.name, fill(intCell, 0), present)
      case ColumnKind.Int64 =>
        WideInput.nullableLongs(field.name, fill(longCell, 0L), present)
      case ColumnKind.Float64 =>
        WideInput.nullableDoubles(field.name, fill(doubleCell, 0.0), present)
      case ColumnKind.Float32 =>
        WideInput.nullableFloats(field.name, fill(floatCell, 0.0f), present)
      case ColumnKind.Bool =>
        WideInput.nullableBools(field.name, fill(boolCell, false), present)
      case ColumnKind.Utf8 =>
        WideInput.nullableStrings(field.name, fill(textCell, ""), present)
      case ColumnKind.Decimal(precision, scale) =>
        WideInput.nullableDecimals(field.name, precision, scale, fill(decimalCell, 0L), present)

  private def intCell(cell: Cell): Option[Int] = cell match
    case Cell.Int32(value) => Some(value)
    case _ => None

  private def longCell(cell: Cell): Option[Long] = cell match
    case Cell.Int64(value) => Some(value)
    case _ => None

  private def doubleCell(cell: Cell): Option[Double] = cell match
    case Cell.Float64(value) => Some(value)
    case _ => None

  private def floatCell(cell: Cell): Option[Float] = cell match
    case Cell.Float32(value) => Some(value)
    case _ => None

  private def boolCell(cell: Cell): Option[Boolean] = cell match
    case Cell.Bool(value) => Some(value)
    case _ => None

  private def textCell(cell: Cell): Option[String] = cell match
    case Cell.Utf8(value) => Some(value)
    case _ => None

  private def decimalCell(cell: Cell): Option[Long] = cell match
    case Cell.Decimal(_, _, value) => Some(value)
    case _ => None

  private def refuse(field: ColumnField, cell: Cell): Nothing =
    throw new IllegalArgumentException(s"${field.name} is $cell, expected ${field.kind}")

  def ints(name: String, values: Array[Int]): WideInput =
    require(name.nonEmpty, "column name must not be empty")
    new IntInput(name, values.clone(), allPresent(values.length), fullyPresent = true)

  def nullableInts(name: String, values: Array[Int], present: Array[Boolean]): WideInput =
    requireLength(name, values.length, present.length)
    new IntInput(name, values.clone(), present.clone(), fullyPresent = false)

  /**
   * Takes `values` and `present` without cloning them, for arrays the caller freshly wrote and no
   * writer touches afterwards: a pair kernel's own output arrays, a filter's freshly written
   * survivors, or one shared all-present bitmap. The partition and the batch the wide scan encodes
   * keep sharing them; nothing in the wide path writes a value or a presence bit. `fullyPresent`
   * tells the wide scan the column has no null, so it encodes an all-valid bitmap without packing
   * the flags row by row; the caller must pass `true` only when every flag is `true`.
   */
  private[scarlet] def ownedInts(
      name: String,
      values: Array[Int],
      present: Array[Boolean],
      fullyPresent: Boolean,
  ): WideInput =
    requireLength(name, values.length, present.length)
    new IntInput(name, values, present, fullyPresent)

  def longs(name: String, values: Array[Long]): WideInput =
    nullableLongs(name, values, allPresent(values.length))

  def nullableLongs(name: String, values: Array[Long], present: Array[Boolean]): WideInput =
    requireLength(name, values.length, present.length)
    new LongInput(name, values.clone(), present.clone())

  def doubles(name: String, values: Array[Double]): WideInput =
    nullableDoubles(name, values, allPresent(values.length))

  def nullableDoubles(name: String, values: Array[Double], present: Array[Boolean]): WideInput =
    requireLength(name, values.length, present.length)
    new DoubleInput(name, values.clone(), present.clone())

  def bools(name: String, values: Array[Boolean]): WideInput =
    nullableBools(name, values, allPresent(values.length))

  def nullableBools(name: String, values: Array[Boolean], present: Array[Boolean]): WideInput =
    requireLength(name, values.length, present.length)
    new BoolInput(name, values.clone(), present.clone())

  def strings(name: String, values: Array[String]): WideInput =
    nullableStrings(name, values, allPresent(values.length))

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  def nullableStrings(name: String, values: Array[String], present: Array[Boolean]): WideInput =
    requireLength(name, values.length, present.length)
    require(values.forall(value => value != null), s"column $name stores null in the value array")
    new StringInput(name, values.clone(), present.clone())

  def decimals(name: String, precision: Int, scale: Int, values: Array[Long]): WideInput =
    nullableDecimals(name, precision, scale, values, allPresent(values.length))

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  def nullableDecimals(
      name: String,
      precision: Int,
      scale: Int,
      values: Array[Long],
      present: Array[Boolean],
  ): WideInput =
    requireLength(name, values.length, present.length)
    DecimalRules.check(precision, scale)
    val copied = values.clone()
    val bits = present.clone()
    var row = 0
    while (row < copied.length) {
      if (bits(row) && !DecimalRules.fits(copied(row), precision)) then
        throw new IllegalArgumentException(s"decimal value does not fit precision $precision")
      row += 1
    }
    new DecimalInput(name, precision, scale, copied, bits)

  def floats(name: String, values: Array[Float]): WideInput =
    nullableFloats(name, values, allPresent(values.length))

  def nullableFloats(name: String, values: Array[Float], present: Array[Boolean]): WideInput =
    requireLength(name, values.length, present.length)
    new FloatInput(name, values.clone(), present.clone())

  private def requireLength(name: String, values: Int, present: Int): Unit =
    require(name.nonEmpty, "column name must not be empty")
    require(values == present, s"column $name presence length $present does not match $values")

  private def allPresent(length: Int): Array[Boolean] =
    val bits = new Array[Boolean](length)
    Arrays.fill(bits, true)
    bits

  private final class IntInput(
      val name: String,
      values: Array[Int],
      present: Array[Boolean],
      val fullyPresent: Boolean,
  ) extends WideInput:
    def length: Int = values.length
    private[scarlet] def toColumn: WideColumn =
      new WideInt32(ColumnField(name, ColumnKind.Int32), values, present, fullyPresent)

  private final class LongInput(val name: String, values: Array[Long], present: Array[Boolean])
      extends WideInput:
    def length: Int = values.length
    private[scarlet] def toColumn: WideColumn =
      new WideInt64(ColumnField(name, ColumnKind.Int64), values, present)

  private final class DoubleInput(
      val name: String,
      values: Array[Double],
      present: Array[Boolean],
  ) extends WideInput:
    def length: Int = values.length
    private[scarlet] def toColumn: WideColumn =
      new WideFloat64(ColumnField(name, ColumnKind.Float64), values, present)

  private final class BoolInput(val name: String, values: Array[Boolean], present: Array[Boolean])
      extends WideInput:
    def length: Int = values.length
    private[scarlet] def toColumn: WideColumn =
      new WideBool(ColumnField(name, ColumnKind.Bool), values, present)

  private final class StringInput(
      val name: String,
      values: Array[String],
      present: Array[Boolean],
  ) extends WideInput:
    def length: Int = values.length
    private[scarlet] def toColumn: WideColumn =
      new WideUtf8(ColumnField(name, ColumnKind.Utf8), values, present)

  private final class FloatInput(val name: String, values: Array[Float], present: Array[Boolean])
      extends WideInput:
    def length: Int = values.length
    private[scarlet] def toColumn: WideColumn =
      new WideFloat32(ColumnField(name, ColumnKind.Float32), values, present)

  private final class DecimalInput(
      val name: String,
      precision: Int,
      scale: Int,
      values: Array[Long],
      present: Array[Boolean],
  ) extends WideInput:
    def length: Int = values.length
    private[scarlet] def toColumn: WideColumn =
      new WideInt64(ColumnField(name, ColumnKind.Decimal(precision, scale)), values, present)

/** One column of a [[WideColumns]] partition. The arrays are owned by the partition. */
private[scarlet] sealed trait WideColumn:
  def field: ColumnField
  def length: Int
  def isPresent(row: Int): Boolean
  def cell(row: Int): Cell
  def renamed(name: String): WideColumn
  def copyRows(rows: Array[Int], count: Int): WideColumn

private[scarlet] final class WideInt32 private[scarlet] (
    val field: ColumnField,
    private[scarlet] val values: Array[Int],
    private[scarlet] val present: Array[Boolean],
    private[scarlet] val fullyPresent: Boolean,
) extends WideColumn:
  def length: Int = values.length
  def isPresent(row: Int): Boolean = present(row)
  def cell(row: Int): Cell = if (present(row)) then Cell.Int32(values(row)) else Cell.Null
  def renamed(name: String): WideColumn =
    new WideInt32(field.copy(name = name), values, present, fullyPresent)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  def copyRows(rows: Array[Int], count: Int): WideColumn =
    val out = new Array[Int](count)
    val bits = new Array[Boolean](count)
    var index = 0
    var all = true
    while (index < count) {
      val row = rows(index)
      bits(index) = present(row)
      if (present(row)) then out(index) = values(row)
      else all = false
      index += 1
    }
    new WideInt32(field, out, bits, all)

private[scarlet] final class WideInt64 private[scarlet] (
    val field: ColumnField,
    private[scarlet] val values: Array[Long],
    private[scarlet] val present: Array[Boolean],
) extends WideColumn:
  def length: Int = values.length
  def isPresent(row: Int): Boolean = present(row)
  def cell(row: Int): Cell =
    if (!present(row)) then Cell.Null
    else
      field.kind match
        case ColumnKind.Decimal(precision, scale) => Cell.Decimal(precision, scale, values(row))
        case _ => Cell.Int64(values(row))
  def renamed(name: String): WideColumn = new WideInt64(field.copy(name = name), values, present)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  def copyRows(rows: Array[Int], count: Int): WideColumn =
    val out = new Array[Long](count)
    val bits = new Array[Boolean](count)
    var index = 0
    while (index < count) {
      val row = rows(index)
      bits(index) = present(row)
      if (present(row)) then out(index) = values(row)
      index += 1
    }
    new WideInt64(field, out, bits)

private[scarlet] final class WideFloat64 private[scarlet] (
    val field: ColumnField,
    private[scarlet] val values: Array[Double],
    private[scarlet] val present: Array[Boolean],
) extends WideColumn:
  def length: Int = values.length
  def isPresent(row: Int): Boolean = present(row)
  def cell(row: Int): Cell = if (present(row)) then Cell.Float64(values(row)) else Cell.Null
  def renamed(name: String): WideColumn =
    new WideFloat64(field.copy(name = name), values, present)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  def copyRows(rows: Array[Int], count: Int): WideColumn =
    val out = new Array[Double](count)
    val bits = new Array[Boolean](count)
    var index = 0
    while (index < count) {
      val row = rows(index)
      bits(index) = present(row)
      if (present(row)) then out(index) = values(row)
      index += 1
    }
    new WideFloat64(field, out, bits)

private[scarlet] final class WideBool private[scarlet] (
    val field: ColumnField,
    private[scarlet] val values: Array[Boolean],
    private[scarlet] val present: Array[Boolean],
) extends WideColumn:
  def length: Int = values.length
  def isPresent(row: Int): Boolean = present(row)
  def cell(row: Int): Cell = if (present(row)) then Cell.Bool(values(row)) else Cell.Null
  def renamed(name: String): WideColumn = new WideBool(field.copy(name = name), values, present)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  def copyRows(rows: Array[Int], count: Int): WideColumn =
    val out = new Array[Boolean](count)
    val bits = new Array[Boolean](count)
    var index = 0
    while (index < count) {
      val row = rows(index)
      bits(index) = present(row)
      if (present(row)) then out(index) = values(row)
      index += 1
    }
    new WideBool(field, out, bits)

private[scarlet] final class WideUtf8 private[scarlet] (
    val field: ColumnField,
    private[scarlet] val values: Array[String],
    private[scarlet] val present: Array[Boolean],
) extends WideColumn:
  def length: Int = values.length
  def isPresent(row: Int): Boolean = present(row)
  def cell(row: Int): Cell = if (present(row)) then Cell.Utf8(values(row)) else Cell.Null
  def renamed(name: String): WideColumn = new WideUtf8(field.copy(name = name), values, present)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  def copyRows(rows: Array[Int], count: Int): WideColumn =
    val out = new Array[String](count)
    val bits = new Array[Boolean](count)
    var index = 0
    while (index < count) {
      val row = rows(index)
      bits(index) = present(row)
      out(index) = if (present(row)) then values(row) else ""
      index += 1
    }
    new WideUtf8(field, out, bits)

private[scarlet] final class WideFloat32 private[scarlet] (
    val field: ColumnField,
    private[scarlet] val values: Array[Float],
    private[scarlet] val present: Array[Boolean],
) extends WideColumn:
  def length: Int = values.length
  def isPresent(row: Int): Boolean = present(row)
  def cell(row: Int): Cell = if (present(row)) then Cell.Float32(values(row)) else Cell.Null
  def renamed(name: String): WideColumn =
    new WideFloat32(field.copy(name = name), values, present)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  def copyRows(rows: Array[Int], count: Int): WideColumn =
    val out = new Array[Float](count)
    val bits = new Array[Boolean](count)
    var index = 0
    while (index < count) {
      val row = rows(index)
      bits(index) = present(row)
      if (present(row)) then out(index) = values(row)
      index += 1
    }
    new WideFloat32(field, out, bits)
