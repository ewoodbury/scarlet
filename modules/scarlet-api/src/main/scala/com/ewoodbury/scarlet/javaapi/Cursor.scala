package com.ewoodbury.scarlet.javaapi

import com.ewoodbury.scarlet.core.{Row as CoreRow, *}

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

object Batch:

  /**
   * Internal bridge for javaapi subpackages. A Scala read of `batch` from this companion would
   * emit a public accessor, so this reads the private field directly.
   */
  private[javaapi] object Access:
    private val batchField: java.lang.reflect.Field =
      val found = classOf[Batch].getDeclaredField("batch")
      found.setAccessible(true)
      found

    def row(handle: Batch, index: Int): Row =
      rowOf(batchOf(handle), index)

    private def batchOf(handle: Batch): ColumnarBatch =
      batchField.get(handle) match
        case found: ColumnarBatch => found
        case _ => throw new IllegalStateException("a Batch is missing its data")

    def rowOf(batch: ColumnarBatch, index: Int): Row =
      if index < 0 || index >= batch.rowCount then
        throw new IllegalArgumentException(s"row $index outside length ${batch.rowCount}")
      new Row(
        CoreRow(
          batch.fields,
          Vector.tabulate(batch.columnCount)(ordinal => cellAt(batch, ordinal, index)),
        ),
      )

    private def cellAt(batch: ColumnarBatch, ordinal: Int, index: Int): Cell =
      val present = batch.presence(ordinal)
      if index >= present.length || !present(index) then Cell.Null
      else
        batch.fields.lift(ordinal) match
          case None =>
            throw new IllegalArgumentException(
              s"column $ordinal outside width ${batch.columnCount}",
            )
          case Some(field) =>
            field.kind match
              case ColumnKind.Int32 => Cell.Int32(batch.ints(ordinal)(index))
              case ColumnKind.Int64 => Cell.Int64(batch.longs(ordinal)(index))
              case ColumnKind.Float64 => Cell.Float64(batch.doubles(ordinal)(index))
              case ColumnKind.Float32 => Cell.Float32(batch.floats(ordinal)(index))
              case ColumnKind.Bool => Cell.Bool(batch.bools(ordinal)(index))
              case ColumnKind.Utf8 => Cell.Utf8(batch.strings(ordinal)(index))
              case ColumnKind.Decimal(precision, scale) =>
                Cell.Decimal(precision, scale, batch.longs(ordinal)(index))
              case ColumnKind.Date => Cell.Date(batch.dates(ordinal)(index))
              case ColumnKind.Timestamp => Cell.Timestamp(batch.timestamps(ordinal)(index))
              case ColumnKind.Time => Cell.Time(batch.times(ordinal)(index))
              case ColumnKind.Binary =>
                Cell.Binary(BinaryBytes(batch.binaries(ordinal)(index).toArray))
              case ColumnKind.Uuid =>
                Cell.Uuid(batch.uuidMsbs(ordinal)(index), batch.uuidLsbs(ordinal)(index))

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
