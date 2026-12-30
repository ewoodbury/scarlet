package com.ewoodbury.scarlet.javaapi

import com.ewoodbury.scarlet.core.internal.ScarletFailure
import com.ewoodbury.scarlet.core.{ColumnField, ColumnarBatch, ColumnarCursor}

/**
 * A closeable cursor over a result's columnar batches. [[hasNext]] and [[next]] behave like an
 * iterator; [[close]] is idempotent and releases the cursor's state. After close, after an error,
 * or after the last batch, `hasNext` is false and `next` throws `NoSuchElementException`. Close a
 * cursor with `try`/`finally` or try-with-resources when stopping before the end.
 */
final class Cursor private[javaapi] (cursor: ColumnarCursor) extends java.lang.AutoCloseable:

  /** True while an unopened batch remains and the cursor is open. */
  def hasNext(): Boolean =
    cursor.hasNext

  /** The next result batch as a columnar view. Throws when the cursor is closed or exhausted. */
  def next(): Batch =
    new Batch(cursor.next())

  /** Releases the cursor's state. Idempotent. */
  override def close(): Unit =
    cursor.close()

/**
 * A read-only columnar view of one result batch: its schema, row count, and per-column typed
 * arrays plus a presence array. Every accessor returns a view over the batch's own storage; the
 * caller must not modify a returned array — copy it before changing it. Values at a `false`
 * presence bit are placeholders and must be ignored.
 */
final class Batch private[javaapi] (private val batch: ColumnarBatch):

  /** The number of rows in this batch. */
  def rowCount(): Int =
    batch.rowCount

  /** The number of columns in this batch. */
  def columnCount(): Int =
    batch.columnCount

  /** The column names, in column order. */
  def columnNames(): Array[String] =
    batch.fields.map(_.name).toArray

  /** The column at `ordinal`, by position. Throws `IllegalArgumentException` when out of range. */
  def column(ordinal: Int): ColumnView =
    if ordinal < 0 || ordinal >= batch.columnCount then
      throw new IllegalArgumentException(s"column $ordinal outside width ${batch.columnCount}")
    new ColumnView(batch, ordinal)

  /**
   * The column named `name`. Throws `IllegalArgumentException` when the batch has no such column.
   */
  def column(name: String): ColumnView =
    val ordinal = batch.fields.indexWhere(field => field.name == name)
    if ordinal < 0 then throw new IllegalArgumentException(s"batch has no column named $name")
    new ColumnView(batch, ordinal)

  /** The row at `index`. Throws `IllegalArgumentException` when out of range. */
  def row(index: Int): Row =
    Row.fromBatch(batch, index)

/**
 * A read-only view of one batch column: its name, kind, presence array, and typed value array.
 * Each typed accessor returns a view over the batch's own storage and throws
 * `IllegalArgumentException` when the column has another kind. A decimal column's [[longValues]]
 * are unscaled.
 */
final class ColumnView private[javaapi] (batch: ColumnarBatch, ordinal: Int):

  /** The column name. */
  def name(): String =
    field.name

  /**
   * The column kind as text: `Int32`, `Int64`, `Float64`, `Float32`, `Bool`, `Utf8`, `Date`,
   * `Timestamp`, `Time`, `Binary`, `Uuid`, or `Decimal(p, s)`.
   */
  def kind(): String = field.kind.label

  /**
   * The presence bitmap: `true` means the cell is present, `false` means null and the value at
   * that slot is a placeholder.
   */
  def present(): Array[Boolean] =
    batch.presence(ordinal)

  /** The `Int32` values. */
  def intValues(): Array[Int] =
    batch.ints(ordinal)

  /** The `Int64` values; for a decimal column, the unscaled values. */
  def longValues(): Array[Long] =
    batch.longs(ordinal)

  /** The `Float64` values. */
  def doubleValues(): Array[Double] =
    batch.doubles(ordinal)

  /** The `Float32` values. */
  def floatValues(): Array[Float] =
    batch.floats(ordinal)

  /** The `Bool` values. */
  def boolValues(): Array[Boolean] =
    batch.bools(ordinal)

  /** The `Utf8` values. */
  def stringValues(): Array[String] =
    batch.strings(ordinal)

  /**
   * Days since 1970-01-01. Throws [[com.ewoodbury.scarlet.core.ScarletUserFailure]] on a mismatch.
   */
  def dateDays(): Array[Int] =
    requireKind("Date")
    batch.dates(ordinal)

  /** Microseconds since 1970-01-01T00:00:00. Throws on a kind mismatch. */
  def timestampMicros(): Array[Long] =
    requireKind("Timestamp")
    batch.timestamps(ordinal)

  /** Microseconds since midnight. Throws on a kind mismatch. */
  def timeMicros(): Array[Long] =
    requireKind("Time")
    batch.times(ordinal)

  /**
   * Unscaled decimal values. Throws when the column is not a decimal, or when a result such as a
   * sum has a value of more than 18 digits: [[decimals]] reads that column.
   */
  def decimalUnscaled(): Array[Long] =
    requireKind("Decimal")
    batch.longs(ordinal)

  /** Decimal values of any precision, with null for an absent value. Throws on another kind. */
  def decimals(): Array[java.math.BigDecimal] =
    requireKind("Decimal")
    batch.decimals(ordinal)

  /**
   * A copy of each binary value. Throws when the column is not binary. The caller may modify the
   * returned arrays.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  def binaryValues(): Array[Array[Byte]] =
    requireKind("Binary")
    val stored = batch.binaries(ordinal)
    val copied = new Array[Array[Byte]](stored.length)
    var index = 0
    while index < stored.length do
      copied(index) = stored(index).toArray
      index += 1
    copied

  /** Most significant bits of a uuid column. Throws when the column is not a uuid. */
  def uuidMsbs(): Array[Long] =
    requireKind("Uuid")
    batch.uuidMsbs(ordinal)

  /** Least significant bits of a uuid column. Throws when the column is not a uuid. */
  def uuidLsbs(): Array[Long] =
    requireKind("Uuid")
    batch.uuidLsbs(ordinal)

  private def requireKind(expected: String): Unit =
    val actual = kind()
    val matches =
      if expected == "Decimal" then actual.startsWith("Decimal(") else actual == expected
    if !matches then throw ScarletFailure.user(s"column ${name()} is $actual, expected $expected")

  private def field: ColumnField =
    batch.fields
      .lift(ordinal)
      .getOrElse(
        throw new IllegalArgumentException(s"column $ordinal outside width ${batch.columnCount}"),
      )
