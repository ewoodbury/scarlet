package com.ewoodbury.scarlet.javaapi

import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind, ColumnarBatch, ColumnarCursor}

/**
 * A closeable cursor over a result's columnar batches. [[hasNext]] and [[next]] behave like an
 * iterator; [[close]] is idempotent and releases the cursor's state. After close, after an error,
 * or after the last batch, `hasNext` is false and `next` throws `NoSuchElementException`. Close a
 * cursor with `try`/`finally` or try-with-resources when stopping before the end.
 */
final class JavaCursor private[javaapi] (cursor: ColumnarCursor) extends java.lang.AutoCloseable:

  /** True while an unopened batch remains and the cursor is open. */
  def hasNext(): Boolean =
    cursor.hasNext

  /** The next result batch as a columnar view. Throws when the cursor is closed or exhausted. */
  def next(): JavaBatch =
    new JavaBatch(cursor.next())

  /** Releases the cursor's state. Idempotent. */
  override def close(): Unit =
    cursor.close()

/**
 * A read-only columnar view of one result batch: its schema, row count, and per-column typed
 * arrays plus a presence array. Every accessor returns a view over the batch's own storage; the
 * caller must not modify a returned array — copy it before changing it. Values at a `false`
 * presence bit are placeholders and must be ignored.
 */
final class JavaBatch private[javaapi] (batch: ColumnarBatch):

  /** The number of rows in this batch. */
  def rowCount(): Int =
    batch.length

  /** The number of columns in this batch. */
  def columnCount(): Int =
    batch.columnCount

  /** The column names, in column order. */
  def columnNames(): Array[String] =
    batch.fields.map(_.name).toArray

  /** The column at `ordinal`, by position. Throws `IllegalArgumentException` when out of range. */
  def column(ordinal: Int): JavaColumn =
    if ordinal < 0 || ordinal >= batch.columnCount then
      throw new IllegalArgumentException(s"column $ordinal outside width ${batch.columnCount}")
    new JavaColumn(batch, ordinal)

  /**
   * The column named `name`. Throws `IllegalArgumentException` when the batch has no such column.
   */
  def column(name: String): JavaColumn =
    val ordinal = batch.fields.indexWhere(field => field.name == name)
    if ordinal < 0 then throw new IllegalArgumentException(s"batch has no column named $name")
    new JavaColumn(batch, ordinal)

/**
 * A read-only view of one batch column: its name, kind, presence array, and typed value array.
 * Each typed accessor returns a view over the batch's own storage and throws
 * `IllegalArgumentException` when the column has another kind. A decimal column's [[longValues]]
 * are unscaled.
 */
final class JavaColumn private[javaapi] (batch: ColumnarBatch, ordinal: Int):

  /** The column name. */
  def name(): String =
    field.name

  /**
   * The column kind as text: `Int32`, `Int64`, `Float64`, `Float32`, `Bool`, `Utf8`, `Date`,
   * `Timestamp`, `Time`, `Binary`, `Uuid`, or `Decimal(p, s)`.
   */
  def kind(): String =
    field.kind match
      case ColumnKind.Int32 => "Int32"
      case ColumnKind.Int64 => "Int64"
      case ColumnKind.Float64 => "Float64"
      case ColumnKind.Float32 => "Float32"
      case ColumnKind.Bool => "Bool"
      case ColumnKind.Utf8 => "Utf8"
      case ColumnKind.Date => "Date"
      case ColumnKind.Timestamp => "Timestamp"
      case ColumnKind.Time => "Time"
      case ColumnKind.Binary => "Binary"
      case ColumnKind.Uuid => "Uuid"
      case ColumnKind.Decimal(precision, scale) => s"Decimal($precision, $scale)"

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

  private def field: ColumnField =
    batch.fields
      .lift(ordinal)
      .getOrElse(
        throw new IllegalArgumentException(s"column $ordinal outside width ${batch.columnCount}"),
      )
