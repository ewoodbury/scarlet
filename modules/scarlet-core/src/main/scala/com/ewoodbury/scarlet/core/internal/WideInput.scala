package com.ewoodbury.scarlet.core.internal

import scala.reflect.ClassTag

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.Check.require

/**
 * One named input column. The copying builders copy the arrays; the `owned*` builders take the
 * caller's arrays without copying under their documented ownership contract.
 */
private[scarlet] sealed trait WideInput:
  def name: String
  def length: Int
  private[scarlet] def toColumn: WideColumn

private[scarlet] object WideInput:

  /** A column of `cells` of `field`'s kind; see `WideInputCells`. */
  def ofCells(field: ColumnField, cells: Vector[Cell]): WideInput =
    WideInputCells.ofCells(field, cells)

  /** Builds `field`'s column from a batch's typed arrays; see `WideInputCells`. */
  private[scarlet] def fromBatch(
      field: ColumnField,
      batch: ColumnarBatch,
      ordinal: Int,
  ): Option[WideInput] =
    WideInputCells.fromBatch(field, batch, ordinal)

  /**
   * A `BinaryInput` column from already-cleaned arrays, for the batch path in `WideInputCells`.
   */
  private[scarlet] def binaryInput(
      name: String,
      values: Array[BinaryBytes],
      present: Array[Boolean],
  ): WideInput =
    new BinaryInput(name, values, present)

  private def allSet(flags: Array[Boolean]): Boolean = WideInputChecks.allSet(flags)

  private def requireNoNull[A <: AnyRef](name: String, values: Array[A]): Unit =
    WideInputChecks.requireNoNull(name, values)

  private def decimalsFit(
      values: Array[Long],
      present: Array[Boolean],
      precision: Int,
  ): Boolean =
    WideInputChecks.decimalsFit(values, present, precision)

  private[scarlet] def decimalsFitDense(values: Array[Long], precision: Int): Boolean =
    WideInputChecks.decimalsFitDense(values, precision)

  private def requireDecimalsFit(
      values: Array[Long],
      present: Array[Boolean],
      precision: Int,
  ): Unit =
    WideInputChecks.requireDecimalsFit(values, present, precision)

  private def requireRows(name: String, values: Int, present: Int, fullyPresent: Boolean): Unit =
    WideInputChecks.requireRows(name, values, present, fullyPresent)

  private def requireLength(name: String, values: Int, present: Int): Unit =
    WideInputChecks.requireLength(name, values, present)

  private def allPresent(length: Int): Array[Boolean] = WideInputChecks.allPresent(length)

  /** An all-null column of `field`'s kind with `length` rows. */
  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  private[scarlet] def allNull(field: ColumnField, length: Int): WideInput =
    val present = new Array[Boolean](length)
    field.kind match
      case ColumnKind.Unsupported(reason) => UnsupportedColumn.refuse(reason)
      case kind: ColumnKind.Nested =>
        of(WideNested.ofCells(field, kind, Vector.fill(length)(Cell.Null)))
      case ColumnKind.Int32 => nullableInts(field.name, Array.ofDim[Int](length), present)
      case ColumnKind.Int64 => nullableLongs(field.name, Array.ofDim[Long](length), present)
      case ColumnKind.Float64 => nullableDoubles(field.name, Array.ofDim[Double](length), present)
      case ColumnKind.Float32 => nullableFloats(field.name, Array.ofDim[Float](length), present)
      case ColumnKind.Bool => nullableBools(field.name, Array.ofDim[Boolean](length), present)
      case ColumnKind.Utf8 =>
        val empty = new Array[String](length)
        java.util.Arrays.fill(empty.asInstanceOf[Array[AnyRef]], "")
        ownedCodedStrings(field.name, empty, present, None, length == 0)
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
    DecimalRules.checkInput(precision, scale)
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

  /**
   * A decimal result column of 128-bit values. Takes the arrays without a copy. A present value
   * past `precision` refuses. A column whose present values all have at most 18 digits is stored
   * as one array.
   */
  private[scarlet] def ownedWideDecimals(
      name: String,
      precision: Int,
      scale: Int,
      highs: Array[Long],
      lows: Array[Long],
      present: Array[Boolean],
  ): WideInput =
    requireLength(name, lows.length, present.length)
    requireLength(name, highs.length, present.length)
    DecimalRules.check(precision, scale)
    if WideInputChecks.narrowDecimals(highs, lows, present, precision) then
      trustedNullableDecimals(name, precision, scale, lows, present)
    else new WideDecimalInput(name, precision, scale, highs, lows, present, allSet(present))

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
      textBytes: Long = 0L,
  ): WideInput =
    requireRows(name, values.length, present.length, fullyPresent)
    coded.foreach(view => requireLength(name, values.length, view.codes.length))
    requireNoNull(name, values)
    new StringInput(name, values, present, fullyPresent, coded, textBytes)

  /**
   * Text held only as dictionary codes. `blank` stands in for the strings, which are made when a
   * reader asks for them.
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

  /**
   * Owned nullable `Time` column. Takes both arrays without copying. Present values must be valid
   * times, as in [[nullableTimes]].
   */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private[scarlet] def ownedNullableTimes(
      name: String,
      values: Array[Long],
      present: Array[Boolean],
  ): WideInput =
    val fullyPresent = allSet(present)
    requireRows(name, values.length, present.length, fullyPresent)
    var row = 0
    while (row < values.length) {
      if (present(row)) then DateRule.requireTime(values(row))
      row += 1
    }
    new TimeInput(name, values, present, fullyPresent)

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
      textBytes: Long = 0L,
  ) extends WideInput:
    def length: Int = coded.fold(values.length)(_.codes.length)
    private[scarlet] def toColumn: WideColumn =
      val field = ColumnField(name, ColumnKind.Utf8)
      new WideUtf8(field, values, present, fullyPresent, coded, textBytes)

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

  /** A column that is built already. */
  private[scarlet] def of(column: WideColumn): WideInput = new BuiltInput(column)

  private final class BuiltInput(column: WideColumn) extends WideInput:
    def name: String = column.field.name
    def length: Int = column.length
    def fullyPresent: Boolean = false
    private[scarlet] def toColumn: WideColumn = column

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

  private final class WideDecimalInput(
      val name: String,
      precision: Int,
      scale: Int,
      highs: Array[Long],
      lows: Array[Long],
      present: Array[Boolean],
      val fullyPresent: Boolean,
  ) extends WideInput:
    def length: Int = lows.length
    private[scarlet] def toColumn: WideColumn =
      new WideInt128(
        ColumnField(name, ColumnKind.Decimal(precision, scale)),
        highs,
        lows,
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
