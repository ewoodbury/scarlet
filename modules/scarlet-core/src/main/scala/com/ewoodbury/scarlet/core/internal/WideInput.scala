package com.ewoodbury.scarlet.core.internal

import java.util.Arrays

import scala.annotation.tailrec
import scala.reflect.ClassTag

import com.ewoodbury.scarlet.core.*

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
        def column[A](
            values: Array[A],
            present: Array[Boolean],
        )(build: Array[A] => WideInput): Option[WideInput] =
          if present.length == batch.length && values.length == batch.length then
            Some(build(values))
          else None
        BatchAccess.column(batch, ordinal) match
          case source: WideInt32 =>
            val present = source.present
            column(source.values, present)(values => nullableInts(field.name, values, present))
          case source: WideInt64 =>
            val present = source.present
            field.kind match
              case ColumnKind.Decimal(precision, scale) =>
                column(source.values, present)(values =>
                  nullableDecimals(field.name, precision, scale, values, present),
                )
              case _ =>
                column(source.values, present)(values =>
                  nullableLongs(field.name, values, present),
                )
          case source: WideFloat64 =>
            val present = source.present
            column(source.values, present)(values => nullableDoubles(field.name, values, present))
          case source: WideFloat32 =>
            val present = source.present
            column(source.values, present)(values => nullableFloats(field.name, values, present))
          case source: WideBool =>
            val present = source.present
            column(source.values, present)(values => nullableBools(field.name, values, present))
          case source: WideUtf8 =>
            val present = source.present
            column(source.values, present) { values =>
              val cleaned =
                Array.tabulate(values.length)(row => if present(row) then values(row) else "")
              ownedNullableStrings(field.name, cleaned, present.clone())
            }
          case source: WideDate =>
            val present = source.present
            column(source.values, present)(values => nullableDates(field.name, values, present))
          case source: WideTimestamp =>
            val present = source.present
            column(source.values, present)(values =>
              nullableTimestamps(field.name, values, present),
            )
          case source: WideTime =>
            val present = source.present
            column(source.values, present)(values => nullableTimes(field.name, values, present))
          case source: WideBinary =>
            val present = source.present
            column(source.values, present) { values =>
              val cleaned = Array.tabulate(values.length) { row =>
                if present(row) then values(row) else BinaryBytes.empty
              }
              requireLength(field.name, cleaned.length, present.length)
              requireNoNull(field.name, cleaned)
              new BinaryInput(field.name, cleaned, present.clone())
            }
          case source: WideUuid =>
            val present = source.present
            if source.msbs.length == batch.length && source.lssbs.length == batch.length then
              Some(nullableUuids(field.name, source.msbs, source.lssbs, present))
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
        // Fresh zero-filled array with every row null: no value can overflow precision.
        trustedNullableDecimals(field.name, precision, scale, Array.ofDim[Long](length), present)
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
    requireRows(name, values.length, present.length, fullyPresent)
    new IntInput(name, values, present, fullyPresent)

  def longs(name: String, values: Array[Long]): WideInput =
    nullableLongs(name, values, allPresent(values.length))

  def nullableLongs(name: String, values: Array[Long], present: Array[Boolean]): WideInput =
    requireLength(name, values.length, present.length)
    new LongInput(
      name,
      values.clone(),
      present.clone(),
      fullyPresent = allSet(present),
    )

  def doubles(name: String, values: Array[Double]): WideInput =
    nullableDoubles(name, values, allPresent(values.length))

  def nullableDoubles(name: String, values: Array[Double], present: Array[Boolean]): WideInput =
    requireLength(name, values.length, present.length)
    new DoubleInput(
      name,
      values.clone(),
      present.clone(),
      fullyPresent = allSet(present),
    )

  def bools(name: String, values: Array[Boolean]): WideInput =
    nullableBools(name, values, allPresent(values.length))

  def nullableBools(name: String, values: Array[Boolean], present: Array[Boolean]): WideInput =
    requireLength(name, values.length, present.length)
    new BoolInput(
      name,
      values.clone(),
      present.clone(),
      fullyPresent = allSet(present),
    )

  def strings(name: String, values: Array[String]): WideInput =
    nullableStrings(name, values, allPresent(values.length))

  def nullableStrings(name: String, values: Array[String], present: Array[Boolean]): WideInput =
    requireLength(name, values.length, present.length)
    requireNoNull(name, values)
    new StringInput(
      name,
      values.clone(),
      present.clone(),
      fullyPresent = allSet(present),
    )

  def decimals(name: String, precision: Int, scale: Int, values: Array[Long]): WideInput =
    nullableDecimals(name, precision, scale, values, allPresent(values.length))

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
    if !decimalsFit(copied, bits, precision) then
      throw new IllegalArgumentException(s"decimal value does not fit precision $precision")
    new DecimalInput(
      name,
      precision,
      scale,
      copied,
      bits,
      fullyPresent = allSet(bits),
    )

  def floats(name: String, values: Array[Float]): WideInput =
    nullableFloats(name, values, allPresent(values.length))

  def nullableFloats(name: String, values: Array[Float], present: Array[Boolean]): WideInput =
    requireLength(name, values.length, present.length)
    new FloatInput(
      name,
      values.clone(),
      present.clone(),
      fullyPresent = allSet(present),
    )

  /** Days since 1970-01-01. Copies `values`. */
  def dates(name: String, values: Array[Int]): WideInput =
    nullableDates(name, values, allPresent(values.length))

  /** Days since 1970-01-01. A clear presence bit is null and stores `0`. Copies both arrays. */
  def nullableDates(name: String, values: Array[Int], present: Array[Boolean]): WideInput =
    requireLength(name, values.length, present.length)
    new DateInput(
      name,
      values.clone(),
      present.clone(),
      fullyPresent = allSet(present),
    )

  /** Microseconds since 1970-01-01T00:00:00, with no zone. Copies `values`. */
  def timestamps(name: String, values: Array[Long]): WideInput =
    nullableTimestamps(name, values, allPresent(values.length))

  /**
   * Microseconds since 1970-01-01T00:00:00, with no zone. A clear presence bit is null and stores
   * `0`. Copies both arrays.
   */
  def nullableTimestamps(name: String, values: Array[Long], present: Array[Boolean]): WideInput =
    requireLength(name, values.length, present.length)
    new TimestampInput(
      name,
      values.clone(),
      present.clone(),
      fullyPresent = allSet(present),
    )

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
    new TimeInput(name, copied, bits, fullyPresent = allSet(bits))

  /** Binary columns. Copies the value array; [[BinaryBytes]] values are immutable. */
  def binaries(name: String, values: Array[BinaryBytes]): WideInput =
    nullableBinaries(name, values, allPresent(values.length))

  /**
   * Nullable `Binary` column. A clear presence bit is null and stores the empty value. Copies the
   * value array; the elements are immutable. The value array must not contain null.
   */
  def nullableBinaries(
      name: String,
      values: Array[BinaryBytes],
      present: Array[Boolean],
  ): WideInput =
    requireLength(name, values.length, present.length)
    requireNoNull(name, values)
    new BinaryInput(
      name,
      values.clone(),
      present.clone(),
      fullyPresent = allSet(present),
    )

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
    new UuidInput(
      name,
      msbs.clone(),
      lssbs.clone(),
      present.clone(),
      fullyPresent = allSet(present),
    )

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
    ownedInts(name, values, present, fullyPresent = allSet(present))

  /** Alias for [[ownedNullableInts]]. */
  def ownedInts(name: String, values: Array[Int], present: Array[Boolean]): WideInput =
    ownedNullableInts(name, values, present)

  /**
   * Owned dense `Int64` column. Takes `values` without copying. The caller must not modify
   * `values` after this call; the partition and the engine's encoded batch may share the array and
   * never write it.
   */
  def ownedLongs(name: String, values: Array[Long]): WideInput =
    ownedLongs(name, values, allPresent(values.length), fullyPresent = true)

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
    ownedLongs(name, values, present, fullyPresent = allSet(present))

  private[scarlet] def ownedLongs(
      name: String,
      values: Array[Long],
      present: Array[Boolean],
      fullyPresent: Boolean,
  ): WideInput =
    requireRows(name, values.length, present.length, fullyPresent)
    new LongInput(name, values, present, fullyPresent)

  /** Alias for [[ownedNullableLongs]]. */
  def ownedLongs(name: String, values: Array[Long], present: Array[Boolean]): WideInput =
    ownedNullableLongs(name, values, present)

  /**
   * Owned dense `Float64` column. Takes `values` without copying. The caller must not modify
   * `values` after this call; the partition and the engine's encoded batch may share the array and
   * never write it.
   */
  def ownedDoubles(name: String, values: Array[Double]): WideInput =
    ownedDoubles(name, values, allPresent(values.length), fullyPresent = true)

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
    ownedDoubles(name, values, present, fullyPresent = allSet(present))

  private[scarlet] def ownedDoubles(
      name: String,
      values: Array[Double],
      present: Array[Boolean],
      fullyPresent: Boolean,
  ): WideInput =
    requireRows(name, values.length, present.length, fullyPresent)
    new DoubleInput(name, values, present, fullyPresent)

  /** Alias for [[ownedNullableDoubles]]. */
  def ownedDoubles(name: String, values: Array[Double], present: Array[Boolean]): WideInput =
    ownedNullableDoubles(name, values, present)

  /**
   * Owned dense `Bool` column. Takes `values` without copying. The caller must not modify `values`
   * after this call; the partition and the engine's encoded batch may share the array and never
   * write it.
   */
  def ownedBools(name: String, values: Array[Boolean]): WideInput =
    ownedBools(name, values, allPresent(values.length), fullyPresent = true)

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
    ownedBools(name, values, present, fullyPresent = allSet(present))

  private[scarlet] def ownedBools(
      name: String,
      values: Array[Boolean],
      present: Array[Boolean],
      fullyPresent: Boolean,
  ): WideInput =
    requireRows(name, values.length, present.length, fullyPresent)
    new BoolInput(name, values, present, fullyPresent)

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
    ownedCodedStrings(name, values, present, None)

  /**
   * [[ownedNullableStrings]] that also keeps the decoder's dictionary view, when it has one, so
   * the engine need not rediscover each row's code. `coded` follows the [[Utf8Codes]] contract.
   */
  def ownedCodedStrings(
      name: String,
      values: Array[String],
      present: Array[Boolean],
      coded: Option[Utf8Codes],
  ): WideInput =
    ownedCodedStrings(name, values, present, coded, fullyPresent = allSet(present))

  private[scarlet] def ownedCodedStrings(
      name: String,
      values: Array[String],
      present: Array[Boolean],
      coded: Option[Utf8Codes],
      fullyPresent: Boolean,
  ): WideInput =
    requireRows(name, values.length, present.length, fullyPresent)
    coded.foreach(view => requireLength(name, values.length, view.codes.length))
    requireNoNull(name, values)
    new StringInput(name, values, present, fullyPresent, coded)

  /**
   * Text held only as dictionary codes, for a reader that never asks for a row's string. `blank`
   * stands in for the strings and may be any length.
   */
  private[scarlet] def codedText(
      name: String,
      coded: Utf8Codes,
      blank: Array[String],
      present: Array[Boolean],
      fullyPresent: Boolean,
  ): WideInput =
    requireRows(name, coded.codes.length, present.length, fullyPresent)
    new StringInput(name, blank, present, fullyPresent, Some(coded))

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
    ownedFloats(name, values, allPresent(values.length), fullyPresent = true)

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
    ownedFloats(name, values, present, fullyPresent = allSet(present))

  private[scarlet] def ownedFloats(
      name: String,
      values: Array[Float],
      present: Array[Boolean],
      fullyPresent: Boolean,
  ): WideInput =
    requireRows(name, values.length, present.length, fullyPresent)
    new FloatInput(name, values, present, fullyPresent)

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
    requireLength(name, values.length, values.length)
    DecimalRules.check(precision, scale)
    if !decimalsFitDense(values, precision) then
      throw new IllegalArgumentException(s"decimal value does not fit precision $precision")
    new DecimalInput(
      name,
      precision,
      scale,
      values,
      allPresent(values.length),
      fullyPresent = true,
    )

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
    ownedDecimals(name, precision, scale, values, present, fullyPresent = allSet(present))

  private[scarlet] def ownedDecimals(
      name: String,
      precision: Int,
      scale: Int,
      values: Array[Long],
      present: Array[Boolean],
      fullyPresent: Boolean,
  ): WideInput =
    requireRows(name, values.length, present.length, fullyPresent)
    DecimalRules.check(precision, scale)
    if fullyPresent then
      if !decimalsFitDense(values, precision) then
        throw new IllegalArgumentException(s"decimal value does not fit precision $precision")
    else requireDecimalsFit(values, present, precision)
    new DecimalInput(name, precision, scale, values, present, fullyPresent)

  /** Alias for [[ownedNullableDecimals]]. */
  def ownedDecimals(
      name: String,
      precision: Int,
      scale: Int,
      values: Array[Long],
      present: Array[Boolean],
  ): WideInput =
    ownedNullableDecimals(name, precision, scale, values, present)

  /**
   * Owned nullable `Decimal` column whose values were already validated against `precision` when
   * they entered the engine (a decoded scan batch re-wrapped by the scan handoff, or an all-null
   * pool of zeros). Skips the per-value precision rescan; the caller must guarantee every present
   * value fits. Untrusted inputs keep [[ownedNullableDecimals]].
   */
  private[scarlet] def trustedNullableDecimals(
      name: String,
      precision: Int,
      scale: Int,
      values: Array[Long],
      present: Array[Boolean],
  ): WideInput =
    trustedNullableDecimals(
      name,
      precision,
      scale,
      values,
      present,
      fullyPresent = allSet(present),
    )

  private[scarlet] def trustedNullableDecimals(
      name: String,
      precision: Int,
      scale: Int,
      values: Array[Long],
      present: Array[Boolean],
      fullyPresent: Boolean,
  ): WideInput =
    requireRows(name, values.length, present.length, fullyPresent)
    DecimalRules.check(precision, scale)
    new DecimalInput(name, precision, scale, values, present, fullyPresent)

  /** Owned nullable `Date` column. Takes both arrays without copying. */
  private[scarlet] def ownedNullableDates(
      name: String,
      values: Array[Int],
      present: Array[Boolean],
  ): WideInput =
    ownedNullableDates(name, values, present, fullyPresent = allSet(present))

  private[scarlet] def ownedNullableDates(
      name: String,
      values: Array[Int],
      present: Array[Boolean],
      fullyPresent: Boolean,
  ): WideInput =
    requireRows(name, values.length, present.length, fullyPresent)
    new DateInput(name, values, present, fullyPresent)

  /** Owned nullable `Timestamp` column. Takes both arrays without copying. */
  private[scarlet] def ownedNullableTimestamps(
      name: String,
      values: Array[Long],
      present: Array[Boolean],
  ): WideInput =
    ownedNullableTimestamps(name, values, present, fullyPresent = allSet(present))

  private[scarlet] def ownedNullableTimestamps(
      name: String,
      values: Array[Long],
      present: Array[Boolean],
      fullyPresent: Boolean,
  ): WideInput =
    requireRows(name, values.length, present.length, fullyPresent)
    new TimestampInput(name, values, present, fullyPresent)

  /** Owned nullable `Binary` column. Takes both arrays without copying. */
  private[scarlet] def ownedNullableBinaries(
      name: String,
      values: Array[BinaryBytes],
      present: Array[Boolean],
  ): WideInput =
    ownedNullableBinaries(name, values, present, fullyPresent = allSet(present))

  private[scarlet] def ownedNullableBinaries(
      name: String,
      values: Array[BinaryBytes],
      present: Array[Boolean],
      fullyPresent: Boolean,
  ): WideInput =
    requireRows(name, values.length, present.length, fullyPresent)
    requireNoNull(name, values)
    new BinaryInput(name, values, present, fullyPresent)

  /** Owned nullable `Uuid` column. Takes all arrays without copying. */
  private[scarlet] def ownedNullableUuids(
      name: String,
      msbs: Array[Long],
      lssbs: Array[Long],
      present: Array[Boolean],
  ): WideInput =
    ownedNullableUuids(name, msbs, lssbs, present, fullyPresent = allSet(present))

  private[scarlet] def ownedNullableUuids(
      name: String,
      msbs: Array[Long],
      lssbs: Array[Long],
      present: Array[Boolean],
      fullyPresent: Boolean,
  ): WideInput =
    requireRows(name, msbs.length, present.length, fullyPresent)
    require(msbs.length == lssbs.length, s"column $name msb and lsb lengths differ")
    new UuidInput(name, msbs, lssbs, present, fullyPresent)

  /** A primitive loop: the collection forall on an array boxes and dispatches per element. */
  private def allSet(flags: Array[Boolean]): Boolean =
    @tailrec
    def loop(index: Int): Boolean =
      if index >= flags.length then true
      else if !flags(index) then false
      else loop(index + 1)
    loop(0)

  private def requireNoNull[A <: AnyRef](name: String, values: Array[A]): Unit =
    @tailrec
    def check(index: Int): Unit =
      if (index < values.length) then
        if (!java.util.Objects.nonNull(values(index))) then
          throw new IllegalArgumentException(
            s"requirement failed: column $name stores null in the value array",
          )
        check(index + 1)
    check(0)

  private def decimalsFit(
      values: Array[Long],
      present: Array[Boolean],
      precision: Int,
  ): Boolean =
    val limit = DecimalRules.pow10(precision)
    val low = -limit
    @tailrec
    def loop(index: Int): Boolean =
      if index + 4 <= values.length then
        val v0 = values(index)
        val v1 = values(index + 1)
        val v2 = values(index + 2)
        val v3 = values(index + 3)
        val ok0 = !present(index) || (if v0 >= 0L then v0 < limit else v0 > low)
        val ok1 = !present(index + 1) || (if v1 >= 0L then v1 < limit else v1 > low)
        val ok2 = !present(index + 2) || (if v2 >= 0L then v2 < limit else v2 > low)
        val ok3 = !present(index + 3) || (if v3 >= 0L then v3 < limit else v3 > low)
        if ok0 && ok1 && ok2 && ok3 then loop(index + 4) else false
      else if index >= values.length then true
      else if !present(index) then loop(index + 1)
      else
        val value = values(index)
        (if value >= 0L then value < limit else value > low) && loop(index + 1)
    loop(0)

  private[scarlet] def decimalsFitDense(values: Array[Long], precision: Int): Boolean =
    val limit = DecimalRules.pow10(precision)
    val low = -limit
    @tailrec
    def loop(index: Int): Boolean =
      if index + 4 <= values.length then
        val v0 = values(index)
        val v1 = values(index + 1)
        val v2 = values(index + 2)
        val v3 = values(index + 3)
        val ok0 = if v0 >= 0L then v0 < limit else v0 > low
        val ok1 = if v1 >= 0L then v1 < limit else v1 > low
        val ok2 = if v2 >= 0L then v2 < limit else v2 > low
        val ok3 = if v3 >= 0L then v3 < limit else v3 > low
        if ok0 && ok1 && ok2 && ok3 then loop(index + 4) else false
      else if index >= values.length then true
      else
        val value = values(index)
        (if value >= 0L then value < limit else value > low) && loop(index + 1)
    loop(0)

  private def requireDecimalsFit(
      values: Array[Long],
      present: Array[Boolean],
      precision: Int,
  ): Unit =
    require(
      decimalsFit(values, present, precision),
      s"decimal value does not fit precision $precision",
    )

  /** The presence flags of a fully present column can be a shared array longer than its rows. */
  private def requireRows(name: String, values: Int, present: Int, fullyPresent: Boolean): Unit =
    requireLength(name, values, if fullyPresent && present > values then values else present)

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

  private final class LongInput(
      val name: String,
      values: Array[Long],
      present: Array[Boolean],
      val fullyPresent: Boolean = false,
  ) extends WideInput:
    def length: Int = values.length
    private[scarlet] def toColumn: WideColumn =
      new WideInt64(ColumnField(name, ColumnKind.Int64), values, present, fullyPresent)

  private final class DoubleInput(
      val name: String,
      values: Array[Double],
      present: Array[Boolean],
      val fullyPresent: Boolean = false,
  ) extends WideInput:
    def length: Int = values.length
    private[scarlet] def toColumn: WideColumn =
      new WideFloat64(ColumnField(name, ColumnKind.Float64), values, present, fullyPresent)

  private final class BoolInput(
      val name: String,
      values: Array[Boolean],
      present: Array[Boolean],
      val fullyPresent: Boolean = false,
  ) extends WideInput:
    def length: Int = values.length
    private[scarlet] def toColumn: WideColumn =
      new WideBool(ColumnField(name, ColumnKind.Bool), values, present, fullyPresent)

  private final class StringInput(
      val name: String,
      values: Array[String],
      present: Array[Boolean],
      val fullyPresent: Boolean = false,
      coded: Option[Utf8Codes] = None,
  ) extends WideInput:
    def length: Int = coded.fold(values.length)(_.codes.length)
    private[scarlet] def toColumn: WideColumn =
      new WideUtf8(ColumnField(name, ColumnKind.Utf8), values, present, fullyPresent, coded)

  private final class FloatInput(
      val name: String,
      values: Array[Float],
      present: Array[Boolean],
      val fullyPresent: Boolean = false,
  ) extends WideInput:
    def length: Int = values.length
    private[scarlet] def toColumn: WideColumn =
      new WideFloat32(ColumnField(name, ColumnKind.Float32), values, present, fullyPresent)

  private final class DateInput(
      val name: String,
      values: Array[Int],
      present: Array[Boolean],
      val fullyPresent: Boolean = false,
  ) extends WideInput:
    def length: Int = values.length
    private[scarlet] def toColumn: WideColumn =
      new WideDate(ColumnField(name, ColumnKind.Date), values, present, fullyPresent)

  private final class TimestampInput(
      val name: String,
      values: Array[Long],
      present: Array[Boolean],
      val fullyPresent: Boolean = false,
  ) extends WideInput:
    def length: Int = values.length
    private[scarlet] def toColumn: WideColumn =
      new WideTimestamp(ColumnField(name, ColumnKind.Timestamp), values, present, fullyPresent)

  private final class TimeInput(
      val name: String,
      values: Array[Long],
      present: Array[Boolean],
      val fullyPresent: Boolean = false,
  ) extends WideInput:
    def length: Int = values.length
    private[scarlet] def toColumn: WideColumn =
      new WideTime(ColumnField(name, ColumnKind.Time), values, present, fullyPresent)

  private final class BinaryInput(
      val name: String,
      values: Array[BinaryBytes],
      present: Array[Boolean],
      val fullyPresent: Boolean = false,
  ) extends WideInput:
    def length: Int = values.length
    private[scarlet] def toColumn: WideColumn =
      new WideBinary(ColumnField(name, ColumnKind.Binary), values, present, fullyPresent)

  private final class UuidInput(
      val name: String,
      msbs: Array[Long],
      lssbs: Array[Long],
      present: Array[Boolean],
      val fullyPresent: Boolean = false,
  ) extends WideInput:
    def length: Int = msbs.length
    private[scarlet] def toColumn: WideColumn =
      new WideUuid(ColumnField(name, ColumnKind.Uuid), msbs, lssbs, present, fullyPresent)

  private final class DecimalInput(
      val name: String,
      precision: Int,
      scale: Int,
      values: Array[Long],
      present: Array[Boolean],
      val fullyPresent: Boolean = false,
  ) extends WideInput:
    def length: Int = values.length
    private[scarlet] def toColumn: WideColumn =
      new WideInt64(
        ColumnField(name, ColumnKind.Decimal(precision, scale)),
        values,
        present,
        fullyPresent,
      )

/** One column of a [[WideColumns]] partition. The arrays are owned by the partition. */
private[scarlet] trait WideColumn:
  def field: ColumnField
  def length: Int
  def isPresent(row: Int): Boolean
  def cell(row: Int): Cell
  def renamed(name: String): WideColumn
  def copyRows(rows: Array[Int], count: Int): WideColumn
