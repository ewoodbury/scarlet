package com.ewoodbury.scarlet.javaapi

import java.lang.invoke.MethodHandles
import java.math.BigDecimal
import java.time.{Instant, LocalDate, LocalTime}
import java.util.UUID

import scala.annotation.unused

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*

/**
 * A Java-friendly table: named primitive columns over the engine's wide-row collection. Build one
 * with `Table.builder`; the builder copies the arrays it is given, so the caller may modify them
 * afterwards. A table is immutable once built and is any action target: [[ScarletEngine]],
 * `com.ewoodbury.scarlet.javaapi.sql.Sql`, or any engine action.
 */
final class Table private[javaapi] (
    @unused private val collection: Dataset[Row],
    private val fields: Vector[ColumnField],
):

  /** The number of columns, in build order. */
  def columnCount(): Int =
    fields.length

  /** The column names, in build order. */
  def columnNames(): Array[String] =
    fields.map(_.name).toArray

/** Builds a [[Table]] from named columns. */
object Table:

  /**
   * Internal bridge for javaapi subpackages. A Scala read of `collection` from this companion
   * would emit a public accessor, so this uses a `MethodHandles` getter.
   */
  private[javaapi] object Access:
    private val collectionGetter =
      val lookup = MethodHandles.privateLookupIn(classOf[Table], MethodHandles.lookup())
      lookup.findGetter(classOf[Table], "collection", classOf[Dataset[?]])

    def collection(table: Table): Dataset[Row] =
      collectionGetter.invoke(table) match
        case found: Dataset[Row] @unchecked => found
        case _ => throw new IllegalStateException("a Table is missing its data")

  /** Starts an empty builder. */
  def builder(): Builder =
    new Builder(Vector.empty, Vector.empty)

  /**
   * A lazy table over `source`. Rows are read when an action runs. The engine closes each scan.
   */
  def from(source: com.ewoodbury.scarlet.javaapi.TableSource): Table =
    new Table(TableSources.dataset(source), Columns.Access.fields(source.columns()))

  /**
   * A table whose columns are the components of `recordClass`, in declaration order. `rows` is
   * read immediately. A boxed component may be null; a primitive null, a non-record class, or an
   * unmapped component type is refused and the message names the field.
   */
  def fromRecords[R](recordClass: Class[R], rows: java.lang.Iterable[R]): Table =
    Records.fromRecords(recordClass, rows)

  /**
   * Collects named columns and builds the table. Each column keeps the order it was added; names
   * must be unique. Building runs nothing: the table is a plan until an action executes it.
   */
  final class Builder private[javaapi] (inputs: Vector[WideInput], fields: Vector[ColumnField]):

    /** Adds an `Int32` column named `name`, copying `values`. */
    def int32(name: String, values: Array[Int]): Builder =
      add(ColumnField(name, ColumnKind.Int32), WideInput.ints(name, values))

    /**
     * Adds a nullable `Int32` column: `present(i)` true means `values(i)` is stored, false means
     * the cell is null (the value at that slot is ignored; it must not be null).
     */
    def nullableInt32(name: String, values: Array[Int], present: Array[Boolean]): Builder =
      add(ColumnField(name, ColumnKind.Int32), WideInput.nullableInts(name, values, present))

    /** Adds an `Int64` column named `name`, copying `values`. */
    def int64(name: String, values: Array[Long]): Builder =
      add(ColumnField(name, ColumnKind.Int64), WideInput.longs(name, values))

    /** Adds a nullable `Int64` column; see [[nullableInt32]] for the `present` contract. */
    def nullableInt64(name: String, values: Array[Long], present: Array[Boolean]): Builder =
      add(ColumnField(name, ColumnKind.Int64), WideInput.nullableLongs(name, values, present))

    /** Adds a `Float64` column named `name`, copying `values`. */
    def float64(name: String, values: Array[Double]): Builder =
      add(ColumnField(name, ColumnKind.Float64), WideInput.doubles(name, values))

    /** Adds a nullable `Float64` column; see [[nullableInt32]] for the `present` contract. */
    def nullableFloat64(name: String, values: Array[Double], present: Array[Boolean]): Builder =
      add(ColumnField(name, ColumnKind.Float64), WideInput.nullableDoubles(name, values, present))

    /** Adds a `Float32` column named `name`, copying `values`. */
    def float32(name: String, values: Array[Float]): Builder =
      add(ColumnField(name, ColumnKind.Float32), WideInput.floats(name, values))

    /** Adds a nullable `Float32` column; see [[nullableInt32]] for the `present` contract. */
    def nullableFloat32(name: String, values: Array[Float], present: Array[Boolean]): Builder =
      add(ColumnField(name, ColumnKind.Float32), WideInput.nullableFloats(name, values, present))

    /** Adds a `Bool` column named `name`, copying `values`. */
    def bool(name: String, values: Array[Boolean]): Builder =
      add(ColumnField(name, ColumnKind.Bool), WideInput.bools(name, values))

    /** Adds a nullable `Bool` column; see [[nullableInt32]] for the `present` contract. */
    def nullableBool(name: String, values: Array[Boolean], present: Array[Boolean]): Builder =
      add(ColumnField(name, ColumnKind.Bool), WideInput.nullableBools(name, values, present))

    /** Adds a `Utf8` column named `name`, copying `values`; entries must not be null. */
    def utf8(name: String, values: Array[String]): Builder =
      add(ColumnField(name, ColumnKind.Utf8), WideInput.strings(name, values))

    /** Adds a nullable `Utf8` column; see [[nullableInt32]] for the `present` contract. */
    def nullableUtf8(name: String, values: Array[String], present: Array[Boolean]): Builder =
      add(ColumnField(name, ColumnKind.Utf8), WideInput.nullableStrings(name, values, present))

    /**
     * Adds a `Decimal(precision, scale)` column of unscaled `Int64` values named `name`, copying
     * `values`; every stored value must fit the precision.
     */
    def decimal(name: String, precision: Int, scale: Int, values: Array[Long]): Builder =
      add(
        ColumnField(name, ColumnKind.Decimal(precision, scale)),
        WideInput.decimals(name, precision, scale, values),
      )

    /** Adds a nullable decimal column; see [[nullableInt32]] for the `present` contract. */
    def nullableDecimal(
        name: String,
        precision: Int,
        scale: Int,
        values: Array[Long],
        present: Array[Boolean],
    ): Builder =
      add(
        ColumnField(name, ColumnKind.Decimal(precision, scale)),
        WideInput.nullableDecimals(name, precision, scale, values, present),
      )

    /** Adds a `Date` column of days since 1970-01-01, copying `values`. */
    def date(name: String, values: Array[Int]): Builder =
      add(ColumnField(name, ColumnKind.Date), WideInput.dates(name, values))

    /** Adds a nullable `Date` column; see [[nullableInt32]] for the `present` contract. */
    def nullableDate(name: String, values: Array[Int], present: Array[Boolean]): Builder =
      add(ColumnField(name, ColumnKind.Date), WideInput.nullableDates(name, values, present))

    /** Adds a `Timestamp` column of microseconds since the epoch, copying `values`. */
    def timestamp(name: String, values: Array[Long]): Builder =
      add(ColumnField(name, ColumnKind.Timestamp), WideInput.timestamps(name, values))

    /** Adds a nullable `Timestamp` column; see [[nullableInt32]] for the `present` contract. */
    def nullableTimestamp(name: String, values: Array[Long], present: Array[Boolean]): Builder =
      add(
        ColumnField(name, ColumnKind.Timestamp),
        WideInput.nullableTimestamps(name, values, present),
      )

    /** Adds a `Time` column of microseconds since midnight, copying `values`. */
    def time(name: String, values: Array[Long]): Builder =
      add(ColumnField(name, ColumnKind.Time), WideInput.times(name, values))

    /** Adds a nullable `Time` column; see [[nullableInt32]] for the `present` contract. */
    def nullableTime(name: String, values: Array[Long], present: Array[Boolean]): Builder =
      add(ColumnField(name, ColumnKind.Time), WideInput.nullableTimes(name, values, present))

    /**
     * Adds a `Binary` column, copying each `byte[]`. Entries must not be null. The caller may
     * modify the arrays afterwards.
     */
    def binary(name: String, values: Array[Array[Byte]]): Builder =
      add(ColumnField(name, ColumnKind.Binary), WideInput.binaries(name, copyBytes(name, values)))

    /** Adds a nullable `Binary` column; see [[nullableInt32]] for the `present` contract. */
    def nullableBinary(
        name: String,
        values: Array[Array[Byte]],
        present: Array[Boolean],
    ): Builder =
      add(
        ColumnField(name, ColumnKind.Binary),
        WideInput.nullableBinaries(name, copyBytes(name, values), present),
      )

    /** Adds a `Uuid` column from Java `UUID` values. */
    def uuid(name: String, values: Array[UUID]): Builder =
      val (msbs, lsbs) = uuidBits(name, values)
      add(ColumnField(name, ColumnKind.Uuid), WideInput.uuids(name, msbs, lsbs))

    /** Adds a nullable `Uuid` column from Java `UUID` values. */
    def nullableUuid(name: String, values: Array[UUID], present: Array[Boolean]): Builder =
      val (msbs, lsbs) = uuidBits(name, values)
      add(ColumnField(name, ColumnKind.Uuid), WideInput.nullableUuids(name, msbs, lsbs, present))

    /** Adds a `Date` column from `LocalDate` values, as days since 1970-01-01. */
    def date(name: String, values: Array[LocalDate]): Builder =
      add(ColumnField(name, ColumnKind.Date), WideInput.dates(name, epochDays(name, values)))

    /** Adds a nullable `Date` column from `LocalDate` values. */
    def nullableDate(name: String, values: Array[LocalDate], present: Array[Boolean]): Builder =
      add(
        ColumnField(name, ColumnKind.Date),
        WideInput.nullableDates(name, epochDays(name, values), present),
      )

    /** Adds a `Timestamp` column from `Instant` values, in whole microseconds. */
    def timestamp(name: String, values: Array[Instant]): Builder =
      add(
        ColumnField(name, ColumnKind.Timestamp),
        WideInput.timestamps(name, instantMicros(name, values)),
      )

    /** Adds a nullable `Timestamp` column from `Instant` values. */
    def nullableTimestamp(
        name: String,
        values: Array[Instant],
        present: Array[Boolean],
    ): Builder =
      add(
        ColumnField(name, ColumnKind.Timestamp),
        WideInput.nullableTimestamps(name, instantMicros(name, values), present),
      )

    /** Adds a `Time` column from `LocalTime` values, in whole microseconds since midnight. */
    def time(name: String, values: Array[LocalTime]): Builder =
      add(ColumnField(name, ColumnKind.Time), WideInput.times(name, clockMicros(name, values)))

    /** Adds a nullable `Time` column from `LocalTime` values. */
    def nullableTime(name: String, values: Array[LocalTime], present: Array[Boolean]): Builder =
      add(
        ColumnField(name, ColumnKind.Time),
        WideInput.nullableTimes(name, clockMicros(name, values), present),
      )

    /**
     * Adds a `Decimal(precision, scale)` column from `BigDecimal` values. Each value's scale must
     * equal `scale`, and the unscaled value must fit `precision` and a long.
     */
    def decimal(name: String, precision: Int, scale: Int, values: Array[BigDecimal]): Builder =
      add(
        ColumnField(name, ColumnKind.Decimal(precision, scale)),
        WideInput.decimals(
          name,
          precision,
          scale,
          unscaledDecimals(name, precision, scale, values),
        ),
      )

    /** Adds a nullable decimal column from `BigDecimal` values. */
    def nullableDecimal(
        name: String,
        precision: Int,
        scale: Int,
        values: Array[BigDecimal],
        present: Array[Boolean],
    ): Builder =
      add(
        ColumnField(name, ColumnKind.Decimal(precision, scale)),
        WideInput.nullableDecimals(
          name,
          precision,
          scale,
          unscaledDecimals(name, precision, scale, values),
          present,
        ),
      )

    /** Adds a `Uuid` column from `(msb, lsb)` pairs, copying both arrays. */
    def uuid(name: String, msbs: Array[Long], lsbs: Array[Long]): Builder =
      add(ColumnField(name, ColumnKind.Uuid), WideInput.uuids(name, msbs, lsbs))

    /** Adds a nullable `Uuid` column; see [[nullableInt32]] for the `present` contract. */
    def nullableUuid(
        name: String,
        msbs: Array[Long],
        lsbs: Array[Long],
        present: Array[Boolean],
    ): Builder =
      add(
        ColumnField(name, ColumnKind.Uuid),
        WideInput.nullableUuids(name, msbs, lsbs, present),
      )

    /** Builds the table over one partition. Requires at least one column. */
    def build(): Table =
      build(1)

    /** Builds the table over `numPartitions` partitions. Requires at least one column. */
    private[scarlet] def build(numPartitions: Int): Table =
      require(inputs.nonEmpty, "a table needs at least one column")
      new Table(Dataset.ofColumns(inputs, numPartitions), fields)

    private def add(field: ColumnField, input: WideInput): Builder =
      new Builder(inputs :+ input, fields :+ field)

    @SuppressWarnings(Array("org.wartremover.warts.Null", "org.wartremover.warts.Var"))
    private def copyBytes(name: String, values: Array[Array[Byte]]): Array[BinaryBytes] =
      if values == null then throw ScarletFailure.user(s"column $name values are required")
      val copied = new Array[BinaryBytes](values.length)
      var index = 0
      while index < values.length do
        val cell = values(index)
        if cell == null then
          throw ScarletFailure.user(s"column $name stores null in the value array")
        copied(index) = BinaryBytes(cell)
        index += 1
      copied

    @SuppressWarnings(Array("org.wartremover.warts.Null", "org.wartremover.warts.Var"))
    private def uuidBits(name: String, values: Array[UUID]): (Array[Long], Array[Long]) =
      if values == null then throw ScarletFailure.user(s"column $name values are required")
      val msbs = new Array[Long](values.length)
      val lsbs = new Array[Long](values.length)
      var index = 0
      while index < values.length do
        val id = values(index)
        if id == null then
          throw ScarletFailure.user(s"column $name stores null in the value array")
        msbs(index) = id.getMostSignificantBits
        lsbs(index) = id.getLeastSignificantBits
        index += 1
      (msbs, lsbs)

    @SuppressWarnings(Array("org.wartremover.warts.Null", "org.wartremover.warts.Var"))
    private def epochDays(name: String, values: Array[LocalDate]): Array[Int] =
      if values == null then throw ScarletFailure.user(s"column $name values are required")
      val copied = new Array[Int](values.length)
      var index = 0
      while index < values.length do
        val day = values(index)
        if day == null then
          throw ScarletFailure.user(s"column $name stores null in the value array")
        try copied(index) = Math.toIntExact(day.toEpochDay)
        catch
          case _: ArithmeticException =>
            throw ScarletFailure.user(s"column $name date does not fit")
        index += 1
      copied

    @SuppressWarnings(Array("org.wartremover.warts.Null", "org.wartremover.warts.Var"))
    private def instantMicros(name: String, values: Array[Instant]): Array[Long] =
      if values == null then throw ScarletFailure.user(s"column $name values are required")
      val copied = new Array[Long](values.length)
      var index = 0
      while index < values.length do
        val instant = values(index)
        if instant == null then
          throw ScarletFailure.user(s"column $name stores null in the value array")
        val nanos = instant.getNano
        if nanos % 1000 != 0 then
          throw ScarletFailure.user(
            s"column $name timestamp is not a whole number of microseconds",
          )
        try
          copied(index) =
            Math.addExact(Math.multiplyExact(instant.getEpochSecond, 1000000L), nanos / 1000L)
        catch
          case _: ArithmeticException =>
            throw ScarletFailure.user(s"column $name timestamp does not fit")
        index += 1
      copied

    @SuppressWarnings(Array("org.wartremover.warts.Null", "org.wartremover.warts.Var"))
    private def clockMicros(name: String, values: Array[LocalTime]): Array[Long] =
      if values == null then throw ScarletFailure.user(s"column $name values are required")
      val copied = new Array[Long](values.length)
      var index = 0
      while index < values.length do
        val clock = values(index)
        if clock == null then
          throw ScarletFailure.user(s"column $name stores null in the value array")
        val nanos = clock.toNanoOfDay
        if nanos % 1000 != 0 then
          throw ScarletFailure.user(s"column $name time is not a whole number of microseconds")
        copied(index) = nanos / 1000L
        index += 1
      copied

    @SuppressWarnings(Array("org.wartremover.warts.Null", "org.wartremover.warts.Var"))
    private def unscaledDecimals(
        name: String,
        precision: Int,
        scale: Int,
        values: Array[BigDecimal],
    ): Array[Long] =
      if precision < 1 || precision > DecimalRules.MaxPrecision then
        throw ScarletFailure.user(s"decimal precision $precision")
      if scale < 0 || scale > precision then
        throw ScarletFailure.user(s"decimal scale $scale outside precision $precision")
      if values == null then throw ScarletFailure.user(s"column $name values are required")
      val copied = new Array[Long](values.length)
      var index = 0
      while index < values.length do
        val value = values(index)
        if value == null then
          throw ScarletFailure.user(s"column $name stores null in the value array")
        if value.scale != scale then
          throw ScarletFailure.user(
            s"column $name decimal scale ${value.scale} does not match $scale",
          )
        val unscaled =
          try value.unscaledValue.longValueExact()
          catch
            case _: ArithmeticException =>
              throw ScarletFailure.user(s"column $name decimal does not fit a long")
        if !DecimalRules.fits(unscaled, precision) then
          throw ScarletFailure.user(s"column $name decimal does not fit precision $precision")
        copied(index) = unscaled
        index += 1
      copied
