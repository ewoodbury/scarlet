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
private[scarlet] final class WideColumns private (private val buffers: Vector[WideColumn])
    extends Iterable[Row]:
  val fields: Vector[ColumnField] = buffers.map(_.field)
  val length: Int = buffers.headOption.map(_.length).getOrElse(0)

  override def knownSize: Int = length

  /** The columnar engine's encoded batch of this table, once built. */
  @SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.Null"))
  @volatile private[scarlet] var encoded: AnyRef = null

  def iterator: Iterator[Row] =
    Iterator.tabulate(length)(row => Row(fields, buffers.map(_.cell(row))))

  private[scarlet] def columns: Vector[WideColumn] = buffers

  def rows: Vector[Row] = iterator.toVector

  /** A read-only columnar view of this table. The view shares this table's column storage. */
  def columnar: ColumnarBatch = ColumnarBatch.fromColumns(this)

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

private[scarlet] object WideColumns:

  private[scarlet] def apply(inputs: Vector[WideInput]): WideColumns =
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

/**
 * One named input column. The copying builders copy the arrays; the `owned*` builders take the
 * caller's arrays without copying under their documented ownership contract.
 */
private[scarlet] sealed trait WideInput:
  def name: String
  def length: Int
  private[scarlet] def toColumn: WideColumn

private[scarlet] object WideInput:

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
      case ColumnKind.Date =>
        WideInput.nullableDates(field.name, fill(dateCell, 0), present)
      case ColumnKind.Timestamp =>
        WideInput.nullableTimestamps(field.name, fill(timestampCell, 0L), present)
      case ColumnKind.Time =>
        WideInput.nullableTimes(field.name, fill(timeCell, 0L), present)
      case ColumnKind.Binary =>
        WideInput.nullableBinaries(field.name, fill(binaryCell, BinaryBytes.empty), present)
      case ColumnKind.Uuid =>
        val msbs = new Array[Long](cells.length)
        val lssbs = new Array[Long](cells.length)
        cells.iterator.zipWithIndex.foreach { (cell, row) =>
          cell match
            case Cell.Uuid(msb, lsb) =>
              present(row) = true
              msbs(row) = msb
              lssbs(row) = lsb
            case Cell.Null => ()
            case other => refuse(field, other)
        }
        WideInput.nullableUuids(field.name, msbs, lssbs, present)

  /**
   * Builds `field`'s column straight from a batch's typed arrays and presence array, with no
   * per-cell `Cell` allocation. Returns `None` when the ordinal is outside the batch, the kind
   * differs, or any array length differs from the batch length, so the caller can fall back to the
   * `ofCells` path. The `nullable*` builders copy the arrays, so the batch keeps ownership of its
   * storage. Absent rows keep the batch's placeholder values, which downstream readers ignore;
   * string and binary placeholders are replaced so the builders' non-null contract holds exactly
   * as the cell path's empty placeholders did.
   */
  private[scarlet] def fromBatch(
      field: ColumnField,
      batch: ColumnarBatch,
      ordinal: Int,
  ): Option[WideInput] =
    batch.fields.lift(ordinal) match
      case Some(found) if found.kind == field.kind =>
        val present = batch.presence(ordinal)
        if present.length != batch.length then None
        else
          field.kind match
            case ColumnKind.Int32 =>
              val values = batch.ints(ordinal)
              if values.length == batch.length then Some(nullableInts(field.name, values, present))
              else None
            case ColumnKind.Int64 =>
              val values = batch.longs(ordinal)
              if values.length == batch.length then
                Some(nullableLongs(field.name, values, present))
              else None
            case ColumnKind.Float64 =>
              val values = batch.doubles(ordinal)
              if values.length == batch.length then
                Some(nullableDoubles(field.name, values, present))
              else None
            case ColumnKind.Float32 =>
              val values = batch.floats(ordinal)
              if values.length == batch.length then
                Some(nullableFloats(field.name, values, present))
              else None
            case ColumnKind.Bool =>
              val values = batch.bools(ordinal)
              if values.length == batch.length then
                Some(nullableBools(field.name, values, present))
              else None
            case ColumnKind.Utf8 =>
              val values = batch.strings(ordinal)
              if values.length == batch.length then
                val cleaned = values.zipWithIndex.map { (value, row) =>
                  if present(row) then value else ""
                }
                Some(nullableStrings(field.name, cleaned, present))
              else None
            case ColumnKind.Decimal(precision, scale) =>
              val values = batch.longs(ordinal)
              if values.length == batch.length then
                Some(nullableDecimals(field.name, precision, scale, values, present))
              else None
            case ColumnKind.Date =>
              val values = batch.dates(ordinal)
              if values.length == batch.length then
                Some(nullableDates(field.name, values, present))
              else None
            case ColumnKind.Timestamp =>
              val values = batch.timestamps(ordinal)
              if values.length == batch.length then
                Some(nullableTimestamps(field.name, values, present))
              else None
            case ColumnKind.Time =>
              val values = batch.times(ordinal)
              if values.length == batch.length then
                Some(nullableTimes(field.name, values, present))
              else None
            case ColumnKind.Binary =>
              val values = batch.binaries(ordinal)
              if values.length == batch.length then
                val cleaned = values.zipWithIndex.map { (value, row) =>
                  if present(row) then value else BinaryBytes.empty
                }
                Some(nullableBinaries(field.name, cleaned, present))
              else None
            case ColumnKind.Uuid =>
              val msbs = batch.uuidMsbs(ordinal)
              val lssbs = batch.uuidLsbs(ordinal)
              if msbs.length == batch.length && lssbs.length == batch.length then
                Some(nullableUuids(field.name, msbs, lssbs, present))
              else None
      case _ => None

  /** An all-null column of `field`'s kind with `length` rows. */
  private[scarlet] def allNull(field: ColumnField, length: Int): WideInput =
    val present = Array.fill(length)(false)
    field.kind match
      case ColumnKind.Int32 => nullableInts(field.name, Array.ofDim[Int](length), present)
      case ColumnKind.Int64 => nullableLongs(field.name, Array.ofDim[Long](length), present)
      case ColumnKind.Float64 => nullableDoubles(field.name, Array.ofDim[Double](length), present)
      case ColumnKind.Float32 => nullableFloats(field.name, Array.ofDim[Float](length), present)
      case ColumnKind.Bool => nullableBools(field.name, Array.ofDim[Boolean](length), present)
      case ColumnKind.Utf8 => nullableStrings(field.name, Array.fill(length)(""), present)
      case ColumnKind.Decimal(precision, scale) =>
        nullableDecimals(field.name, precision, scale, Array.ofDim[Long](length), present)
      case ColumnKind.Date => nullableDates(field.name, Array.ofDim[Int](length), present)
      case ColumnKind.Timestamp =>
        nullableTimestamps(field.name, Array.ofDim[Long](length), present)
      case ColumnKind.Time => nullableTimes(field.name, Array.ofDim[Long](length), present)
      case ColumnKind.Binary =>
        nullableBinaries(field.name, Array.fill(length)(BinaryBytes.empty), present)
      case ColumnKind.Uuid =>
        nullableUuids(field.name, Array.ofDim[Long](length), Array.ofDim[Long](length), present)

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

  private def dateCell(cell: Cell): Option[Int] = cell match
    case Cell.Date(days) => Some(days)
    case _ => None

  private def timestampCell(cell: Cell): Option[Long] = cell match
    case Cell.Timestamp(micros) => Some(micros)
    case _ => None

  private def timeCell(cell: Cell): Option[Long] = cell match
    case Cell.Time(micros) => Some(micros)
    case _ => None

  private def binaryCell(cell: Cell): Option[BinaryBytes] = cell match
    case Cell.Binary(value) => Some(value)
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

  /** Days since 1970-01-01. Copies `values`. */
  def dates(name: String, values: Array[Int]): WideInput =
    nullableDates(name, values, allPresent(values.length))

  /** Days since 1970-01-01. A clear presence bit is null and stores `0`. Copies both arrays. */
  def nullableDates(name: String, values: Array[Int], present: Array[Boolean]): WideInput =
    requireLength(name, values.length, present.length)
    new DateInput(name, values.clone(), present.clone())

  /** Microseconds since 1970-01-01T00:00:00, with no zone. Copies `values`. */
  def timestamps(name: String, values: Array[Long]): WideInput =
    nullableTimestamps(name, values, allPresent(values.length))

  /**
   * Microseconds since 1970-01-01T00:00:00, with no zone. A clear presence bit is null and stores
   * `0`. Copies both arrays.
   */
  def nullableTimestamps(name: String, values: Array[Long], present: Array[Boolean]): WideInput =
    requireLength(name, values.length, present.length)
    new TimestampInput(name, values.clone(), present.clone())

  /** Microseconds since midnight, 00:00:00 through 23:59:59.999999. Copies `values`. */
  def times(name: String, values: Array[Long]): WideInput =
    nullableTimes(name, values, allPresent(values.length))

  /**
   * Microseconds since midnight, 00:00:00 through 23:59:59.999999. A clear presence bit is null
   * and stores `0`. An out-of-range present value is refused. Copies both arrays.
   */
  // Validation walks the copied arrays by index; a while loop avoids an iterator allocation.
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  def nullableTimes(name: String, values: Array[Long], present: Array[Boolean]): WideInput =
    requireLength(name, values.length, present.length)
    val copied = values.clone()
    val bits = present.clone()
    var row = 0
    while (row < copied.length) {
      if (bits(row)) then DateRule.requireTime(copied(row))
      row += 1
    }
    new TimeInput(name, copied, bits)

  /** Binary columns. Copies the value array; [[BinaryBytes]] values are immutable. */
  def binaries(name: String, values: Array[BinaryBytes]): WideInput =
    nullableBinaries(name, values, allPresent(values.length))

  /**
   * Nullable `Binary` column. A clear presence bit is null and stores the empty value. Copies the
   * value array; the elements are immutable. The value array must not contain null.
   */
  /* A null element in the value array is a caller error; the check names it like the string
   * contract. */
  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  def nullableBinaries(
      name: String,
      values: Array[BinaryBytes],
      present: Array[Boolean],
  ): WideInput =
    requireLength(name, values.length, present.length)
    require(values.forall(value => value != null), s"column $name stores null in the value array")
    new BinaryInput(name, values.clone(), present.clone())

  /** UUID columns as `(msb, lsb)` pairs. Copies both arrays. */
  def uuids(name: String, msbs: Array[Long], lssbs: Array[Long]): WideInput =
    nullableUuids(name, msbs, lssbs, allPresent(msbs.length))

  /**
   * Nullable `Uuid` column. A clear presence bit is null and stores `0`. Copies both arrays.
   */
  def nullableUuids(
      name: String,
      msbs: Array[Long],
      lssbs: Array[Long],
      present: Array[Boolean],
  ): WideInput =
    requireLength(name, msbs.length, present.length)
    require(msbs.length == lssbs.length, s"column $name msb and lsb lengths differ")
    new UuidInput(name, msbs.clone(), lssbs.clone(), present.clone())

  /**
   * Owned dense `Int32` column. Takes `values` without copying. The caller must not modify
   * `values` after this call; the partition and the engine's encoded batch may share the array and
   * never write it.
   */
  def ownedInts(name: String, values: Array[Int]): WideInput =
    ownedInts(name, values, allPresent(values.length), fullyPresent = true)

  /**
   * Owned nullable `Int32` column. Takes `values` and `present` without copying. The caller must
   * not modify either array after this call; the partition and the engine's encoded batch may
   * share them and never write them.
   */
  def ownedNullableInts(name: String, values: Array[Int], present: Array[Boolean]): WideInput =
    ownedInts(name, values, present, fullyPresent = present.forall(flag => flag))

  /** Alias for [[ownedNullableInts]]. */
  def ownedInts(name: String, values: Array[Int], present: Array[Boolean]): WideInput =
    ownedNullableInts(name, values, present)

  /**
   * Owned dense `Int64` column. Takes `values` without copying. The caller must not modify
   * `values` after this call; the partition and the engine's encoded batch may share the array and
   * never write it.
   */
  def ownedLongs(name: String, values: Array[Long]): WideInput =
    ownedNullableLongs(name, values, allPresent(values.length))

  /**
   * Owned nullable `Int64` column. Takes `values` and `present` without copying. The caller must
   * not modify either array after this call; the partition and the engine's encoded batch may
   * share them and never write them.
   */
  def ownedNullableLongs(
      name: String,
      values: Array[Long],
      present: Array[Boolean],
  ): WideInput =
    requireLength(name, values.length, present.length)
    new LongInput(name, values, present)

  /** Alias for [[ownedNullableLongs]]. */
  def ownedLongs(name: String, values: Array[Long], present: Array[Boolean]): WideInput =
    ownedNullableLongs(name, values, present)

  /**
   * Owned dense `Float64` column. Takes `values` without copying. The caller must not modify
   * `values` after this call; the partition and the engine's encoded batch may share the array and
   * never write it.
   */
  def ownedDoubles(name: String, values: Array[Double]): WideInput =
    ownedNullableDoubles(name, values, allPresent(values.length))

  /**
   * Owned nullable `Float64` column. Takes `values` and `present` without copying. The caller must
   * not modify either array after this call; the partition and the engine's encoded batch may
   * share them and never write them.
   */
  def ownedNullableDoubles(
      name: String,
      values: Array[Double],
      present: Array[Boolean],
  ): WideInput =
    requireLength(name, values.length, present.length)
    new DoubleInput(name, values, present)

  /** Alias for [[ownedNullableDoubles]]. */
  def ownedDoubles(name: String, values: Array[Double], present: Array[Boolean]): WideInput =
    ownedNullableDoubles(name, values, present)

  /**
   * Owned dense `Bool` column. Takes `values` without copying. The caller must not modify `values`
   * after this call; the partition and the engine's encoded batch may share the array and never
   * write it.
   */
  def ownedBools(name: String, values: Array[Boolean]): WideInput =
    ownedNullableBools(name, values, allPresent(values.length))

  /**
   * Owned nullable `Bool` column. Takes `values` and `present` without copying. The caller must
   * not modify either array after this call; the partition and the engine's encoded batch may
   * share them and never write them.
   */
  def ownedNullableBools(
      name: String,
      values: Array[Boolean],
      present: Array[Boolean],
  ): WideInput =
    requireLength(name, values.length, present.length)
    new BoolInput(name, values, present)

  /** Alias for [[ownedNullableBools]]. */
  def ownedBools(name: String, values: Array[Boolean], present: Array[Boolean]): WideInput =
    ownedNullableBools(name, values, present)

  /**
   * Owned dense `Utf8` column. Takes `values` without copying. The caller must not modify `values`
   * after this call; the partition and the engine's encoded batch may share the array and never
   * write it. The value array must not contain null.
   */
  def ownedStrings(name: String, values: Array[String]): WideInput =
    ownedNullableStrings(name, values, allPresent(values.length))

  /**
   * Owned nullable `Utf8` column. Takes `values` and `present` without copying. The caller must
   * not modify either array after this call; the partition and the engine's encoded batch may
   * share them and never write them. The value array must not contain null.
   */
  def ownedNullableStrings(
      name: String,
      values: Array[String],
      present: Array[Boolean],
  ): WideInput =
    requireLength(name, values.length, present.length)
    requireNoNullStrings(name, values)
    new StringInput(name, values, present)

  /** Alias for [[ownedNullableStrings]]. */
  def ownedStrings(
      name: String,
      values: Array[String],
      present: Array[Boolean],
  ): WideInput =
    ownedNullableStrings(name, values, present)

  /**
   * Owned dense `Float32` column. Takes `values` without copying. The caller must not modify
   * `values` after this call; the partition and the engine's encoded batch may share the array and
   * never write it.
   */
  def ownedFloats(name: String, values: Array[Float]): WideInput =
    ownedNullableFloats(name, values, allPresent(values.length))

  /**
   * Owned nullable `Float32` column. Takes `values` and `present` without copying. The caller must
   * not modify either array after this call; the partition and the engine's encoded batch may
   * share them and never write them.
   */
  def ownedNullableFloats(
      name: String,
      values: Array[Float],
      present: Array[Boolean],
  ): WideInput =
    requireLength(name, values.length, present.length)
    new FloatInput(name, values, present)

  /** Alias for [[ownedNullableFloats]]. */
  def ownedFloats(name: String, values: Array[Float], present: Array[Boolean]): WideInput =
    ownedNullableFloats(name, values, present)

  /**
   * Owned dense `Decimal` column; `values` are unscaled longs at `scale`. Takes `values` without
   * copying. The caller must not modify `values` after this call; the partition and the engine's
   * encoded batch may share the array and never write it. Every value must fit `precision`.
   */
  def ownedDecimals(
      name: String,
      precision: Int,
      scale: Int,
      values: Array[Long],
  ): WideInput =
    ownedNullableDecimals(name, precision, scale, values, allPresent(values.length))

  /**
   * Owned nullable `Decimal` column; `values` are unscaled longs at `scale`. Takes `values` and
   * `present` without copying. The caller must not modify either array after this call; the
   * partition and the engine's encoded batch may share them and never write them. Every present
   * value must fit `precision`.
   */
  def ownedNullableDecimals(
      name: String,
      precision: Int,
      scale: Int,
      values: Array[Long],
      present: Array[Boolean],
  ): WideInput =
    requireLength(name, values.length, present.length)
    DecimalRules.check(precision, scale)
    requireDecimalsFit(values, present, precision)
    new DecimalInput(name, precision, scale, values, present)

  /** Alias for [[ownedNullableDecimals]]. */
  def ownedDecimals(
      name: String,
      precision: Int,
      scale: Int,
      values: Array[Long],
      present: Array[Boolean],
  ): WideInput =
    ownedNullableDecimals(name, precision, scale, values, present)

  private def requireNoNullStrings(name: String, values: Array[String]): Unit =
    require(
      values.forall(value => Option(value).isDefined),
      s"column $name stores null in the value array",
    )

  private def requireDecimalsFit(
      values: Array[Long],
      present: Array[Boolean],
      precision: Int,
  ): Unit =
    require(
      values.indices.forall(index =>
        !present(index) || DecimalRules.fits(values(index), precision),
      ),
      s"decimal value does not fit precision $precision",
    )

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

  private final class DateInput(val name: String, values: Array[Int], present: Array[Boolean])
      extends WideInput:
    def length: Int = values.length
    private[scarlet] def toColumn: WideColumn =
      new WideDate(ColumnField(name, ColumnKind.Date), values, present)

  private final class TimestampInput(
      val name: String,
      values: Array[Long],
      present: Array[Boolean],
  ) extends WideInput:
    def length: Int = values.length
    private[scarlet] def toColumn: WideColumn =
      new WideTimestamp(ColumnField(name, ColumnKind.Timestamp), values, present)

  private final class TimeInput(
      val name: String,
      values: Array[Long],
      present: Array[Boolean],
  ) extends WideInput:
    def length: Int = values.length
    private[scarlet] def toColumn: WideColumn =
      new WideTime(ColumnField(name, ColumnKind.Time), values, present)

  private final class BinaryInput(
      val name: String,
      values: Array[BinaryBytes],
      present: Array[Boolean],
  ) extends WideInput:
    def length: Int = values.length
    private[scarlet] def toColumn: WideColumn =
      new WideBinary(ColumnField(name, ColumnKind.Binary), values, present)

  private final class UuidInput(
      val name: String,
      msbs: Array[Long],
      lssbs: Array[Long],
      present: Array[Boolean],
  ) extends WideInput:
    def length: Int = msbs.length
    private[scarlet] def toColumn: WideColumn =
      new WideUuid(ColumnField(name, ColumnKind.Uuid), msbs, lssbs, present)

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

/** Days since 1970-01-01. A clear presence bit stores `0` and is null. */
private[scarlet] final class WideDate private[scarlet] (
    val field: ColumnField,
    private[scarlet] val values: Array[Int],
    private[scarlet] val present: Array[Boolean],
) extends WideColumn:
  def length: Int = values.length
  def isPresent(row: Int): Boolean = present(row)
  def cell(row: Int): Cell = if (present(row)) then Cell.Date(values(row)) else Cell.Null
  def renamed(name: String): WideColumn = new WideDate(field.copy(name = name), values, present)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  def copyRows(rows: Array[Int], count: Int): WideColumn =
    val out = new Array[Int](count)
    val bits = new Array[Boolean](count)
    var index = 0
    while (index < count) {
      val row = rows(index)
      bits(index) = present(row)
      if (present(row)) then out(index) = values(row)
      index += 1
    }
    new WideDate(field, out, bits)

/**
 * Microseconds since 1970-01-01T00:00:00, with no zone. A clear presence bit stores `0` and is
 * null.
 */
private[scarlet] final class WideTimestamp private[scarlet] (
    val field: ColumnField,
    private[scarlet] val values: Array[Long],
    private[scarlet] val present: Array[Boolean],
) extends WideColumn:
  def length: Int = values.length
  def isPresent(row: Int): Boolean = present(row)
  def cell(row: Int): Cell =
    if (present(row)) then Cell.Timestamp(values(row)) else Cell.Null
  def renamed(name: String): WideColumn =
    new WideTimestamp(field.copy(name = name), values, present)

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
    new WideTimestamp(field, out, bits)

/**
 * Microseconds since midnight, 00:00:00 through 23:59:59.999999. A clear bit stores `0` and is
 * null.
 */
private[scarlet] final class WideTime private[scarlet] (
    val field: ColumnField,
    private[scarlet] val values: Array[Long],
    private[scarlet] val present: Array[Boolean],
) extends WideColumn:
  def length: Int = values.length
  def isPresent(row: Int): Boolean = present(row)
  def cell(row: Int): Cell = if (present(row)) then Cell.Time(values(row)) else Cell.Null
  def renamed(name: String): WideColumn = new WideTime(field.copy(name = name), values, present)

  // Row copy fills the owned arrays by index; a while loop avoids an iterator allocation.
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
    new WideTime(field, out, bits)

/**
 * An immutable run of bytes per row. A clear presence bit is null; the stored value of a null row
 * is the empty value and never read.
 */
private[scarlet] final class WideBinary private[scarlet] (
    val field: ColumnField,
    private[scarlet] val values: Array[BinaryBytes],
    private[scarlet] val present: Array[Boolean],
) extends WideColumn:
  def length: Int = values.length
  def isPresent(row: Int): Boolean = present(row)
  def cell(row: Int): Cell = if (present(row)) then Cell.Binary(values(row)) else Cell.Null
  def renamed(name: String): WideColumn =
    new WideBinary(field.copy(name = name), values, present)

  // Row copy fills the owned arrays by index; a while loop avoids an iterator allocation.
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  def copyRows(rows: Array[Int], count: Int): WideColumn =
    val out = new Array[BinaryBytes](count)
    val bits = new Array[Boolean](count)
    var index = 0
    while (index < count) {
      val row = rows(index)
      bits(index) = present(row)
      out(index) = if (present(row)) then values(row) else BinaryBytes.empty
      index += 1
    }
    new WideBinary(field, out, bits)

/**
 * The two longs of a UUID per row. A clear presence bit is null and stores `0`.
 */
private[scarlet] final class WideUuid private[scarlet] (
    val field: ColumnField,
    private[scarlet] val msbs: Array[Long],
    private[scarlet] val lssbs: Array[Long],
    private[scarlet] val present: Array[Boolean],
) extends WideColumn:
  def length: Int = msbs.length
  def isPresent(row: Int): Boolean = present(row)
  def cell(row: Int): Cell =
    if (present(row)) then Cell.Uuid(msbs(row), lssbs(row)) else Cell.Null
  def renamed(name: String): WideColumn =
    new WideUuid(field.copy(name = name), msbs, lssbs, present)

  // Row copy fills the owned arrays by index; a while loop avoids an iterator allocation.
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  def copyRows(rows: Array[Int], count: Int): WideColumn =
    val outMsb = new Array[Long](count)
    val outLsb = new Array[Long](count)
    val bits = new Array[Boolean](count)
    var index = 0
    while (index < count) {
      val row = rows(index)
      bits(index) = present(row)
      if (present(row)) then
        outMsb(index) = msbs(row)
        outLsb(index) = lssbs(row)
      index += 1
    }
    new WideUuid(field, outMsb, outLsb, bits)
