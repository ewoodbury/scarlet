package com.ewoodbury.scarlet.javaapi

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.{BinaryBytes, ColumnField, ColumnKind, Row, WideInput}

/**
 * A Java-friendly table: named primitive columns over the engine's wide-row collection. Build one
 * with `Table.builder`; the builder copies the arrays it is given, so the caller may modify them
 * afterwards. A table is immutable once built and is any action target: [[ScarletEngine]],
 * `com.ewoodbury.scarlet.javaapi.sql.Sql`, or any engine action.
 */
final class Table private[javaapi] (
    collection: Dataset[Row],
    fields: Vector[ColumnField],
):

  Table.Access.register(this, collection, fields)

  /** The number of columns, in build order. */
  def columnCount(): Int =
    fields.length

  /** The column names, in build order. */
  def columnNames(): Array[String] =
    fields.map(_.name).toArray

/** Builds a [[Table]] from named columns. */
object Table:

  /** Internal bridge for javaapi subpackages; keeps the Scala fields off the public class. */
  private[javaapi] object Access:
    private val values =
      java.util.Collections.synchronizedMap(
        new java.util.WeakHashMap[Table, (Dataset[Row], Vector[ColumnField])](),
      )

    def register(
        table: Table,
        collection: Dataset[Row],
        fields: Vector[ColumnField],
    ): Unit =
      val _ = values.put(table, (collection, fields))

    def collection(table: Table): Dataset[Row] =
      Option(values.get(table))
        .map(_._1)
        .getOrElse(throw new IllegalStateException("a Table is missing its data"))

    def fields(table: Table): Vector[ColumnField] =
      Option(values.get(table))
        .map(_._2)
        .getOrElse(throw new IllegalStateException("a Table is missing its data"))

  /** Starts an empty builder. */
  def builder(): Builder =
    new Builder(Vector.empty, Vector.empty)

  /**
   * A lazy table over `source`. Rows are read when an action runs. The engine closes each scan.
   */
  def from(source: TableSource): Table =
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

    /** Adds a `Binary` column, copying `values`. Entries must not be null. */
    def binary(name: String, values: Array[BinaryBytes]): Builder =
      add(ColumnField(name, ColumnKind.Binary), WideInput.binaries(name, values))

    /** Adds a nullable `Binary` column; see [[nullableInt32]] for the `present` contract. */
    def nullableBinary(
        name: String,
        values: Array[BinaryBytes],
        present: Array[Boolean],
    ): Builder =
      add(
        ColumnField(name, ColumnKind.Binary),
        WideInput.nullableBinaries(name, values, present),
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
