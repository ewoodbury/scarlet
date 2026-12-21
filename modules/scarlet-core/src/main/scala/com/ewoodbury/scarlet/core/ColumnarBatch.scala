package com.ewoodbury.scarlet.core

/**
 * A read-only columnar view of one result partition of wide rows.
 *
 * The batch exposes its schema ([[fields]]), row count ([[rowCount]]), and per-column typed arrays
 * plus a presence array. Every accessor returns a view over the batch's own storage; the caller
 * must not modify a returned array, because doing so can corrupt the batch or a cached columnar
 * encoding. Copy an array before changing it. Values at a clear presence bit are placeholders and
 * must be ignored.
 *
 * A batch with a decimal column returns the unscaled `Long` values from [[longs]]; the column's
 * `ColumnField.kind` is `ColumnKind.Decimal(precision, scale)`. A date column returns days since
 * 1970-01-01 from [[dates]]. A timestamp column returns microseconds since 1970-01-01T00:00:00
 * from [[timestamps]] and carries no zone. A time column returns microseconds since midnight from
 * [[times]]. A binary column returns immutable [[BinaryBytes]] values from [[binaries]]. A uuid
 * column returns the two long halves from [[uuidMsbs]] and [[uuidLsbs]].
 */
final class ColumnarBatch private[scarlet] (
    private[scarlet] val buffers: Vector[WideColumn],
):
  /** The schema of this batch, in column order. */
  val fields: Vector[ColumnField] = buffers.map(_.field)

  /** Number of rows in this batch; package-visible alias for [[rowCount]]. */
  private[scarlet] val length: Int = buffers.headOption.map(_.length).getOrElse(0)

  /** Number of rows in this batch. */
  def rowCount: Int = length

  /** Number of columns in this batch. */
  def columnCount: Int = buffers.length

  /**
   * Read-only view of an `Int32` column. The caller must not modify the returned array.
   */
  def ints(ordinal: Int): Array[Int] = column(ordinal) match
    case found: WideInt32 => found.values
    case other => mismatch(ordinal, other, "Int32")

  /**
   * Read-only view of an `Int64` or `Decimal` column; decimal values are unscaled. The caller must
   * not modify the returned array.
   */
  def longs(ordinal: Int): Array[Long] = column(ordinal) match
    case found: WideInt64 => found.values
    case other => mismatch(ordinal, other, "Int64 or Decimal")

  /**
   * Read-only view of a `Float64` column. The caller must not modify the returned array.
   */
  def doubles(ordinal: Int): Array[Double] = column(ordinal) match
    case found: WideFloat64 => found.values
    case other => mismatch(ordinal, other, "Float64")

  /**
   * Read-only view of a `Float32` column. The caller must not modify the returned array.
   */
  def floats(ordinal: Int): Array[Float] = column(ordinal) match
    case found: WideFloat32 => found.values
    case other => mismatch(ordinal, other, "Float32")

  /**
   * Read-only view of a `Bool` column. The caller must not modify the returned array.
   */
  def bools(ordinal: Int): Array[Boolean] = column(ordinal) match
    case found: WideBool => found.values
    case other => mismatch(ordinal, other, "Bool")

  /**
   * Read-only view of a `Utf8` column. The caller must not modify the returned array.
   */
  def strings(ordinal: Int): Array[String] = column(ordinal) match
    case found: WideUtf8 => found.values
    case other => mismatch(ordinal, other, "Utf8")

  /**
   * Read-only view of a `Date` column: days since 1970-01-01. The caller must not modify the
   * returned array.
   */
  def dates(ordinal: Int): Array[Int] = column(ordinal) match
    case found: WideDate => found.values
    case other => mismatch(ordinal, other, "Date")

  /**
   * Read-only view of a `Timestamp` column: microseconds since 1970-01-01T00:00:00, with no zone.
   * The caller must not modify the returned array.
   */
  def timestamps(ordinal: Int): Array[Long] = column(ordinal) match
    case found: WideTimestamp => found.values
    case other => mismatch(ordinal, other, "Timestamp")

  /**
   * Read-only view of a `Time` column: microseconds since midnight, 00:00:00 through
   * 23:59:59.999999. The caller must not modify the returned array.
   */
  def times(ordinal: Int): Array[Long] = column(ordinal) match
    case found: WideTime => found.values
    case other => mismatch(ordinal, other, "Time")

  /**
   * Read-only view of a `Binary` column. The caller must not modify the returned array, and the
   * values are immutable.
   */
  def binaries(ordinal: Int): Array[BinaryBytes] = column(ordinal) match
    case found: WideBinary => found.values
    case other => mismatch(ordinal, other, "Binary")

  /**
   * Read-only view of the most significant longs of a `Uuid` column. The caller must not modify
   * the returned array.
   */
  def uuidMsbs(ordinal: Int): Array[Long] = column(ordinal) match
    case found: WideUuid => found.msbs
    case other => mismatch(ordinal, other, "Uuid")

  /**
   * Read-only view of the least significant longs of a `Uuid` column. The caller must not modify
   * the returned array.
   */
  def uuidLsbs(ordinal: Int): Array[Long] = column(ordinal) match
    case found: WideUuid => found.lssbs
    case other => mismatch(ordinal, other, "Uuid")

  /**
   * Read-only presence bitmap of any column; `true` means present and `false` means null. The
   * caller must not modify the returned array.
   */
  def presence(ordinal: Int): Array[Boolean] = column(ordinal) match
    case found: WideInt32 => found.present
    case found: WideInt64 => found.present
    case found: WideFloat64 => found.present
    case found: WideFloat32 => found.present
    case found: WideBool => found.present
    case found: WideUtf8 => found.present
    case found: WideDate => found.present
    case found: WideTimestamp => found.present
    case found: WideTime => found.present
    case found: WideBinary => found.present
    case found: WideUuid => found.present

  private def column(ordinal: Int): WideColumn =
    buffers
      .lift(ordinal)
      .getOrElse(
        throw new IllegalArgumentException(s"column $ordinal outside width ${buffers.size}"),
      )

  private def mismatch(ordinal: Int, found: WideColumn, expected: String): Nothing =
    throw new IllegalArgumentException(
      s"column $ordinal is ${found.field.kind}, expected $expected",
    )

object ColumnarBatch:

  /** A one-column Int32 batch. Copying: the caller's array is not retained. */
  def ofInt32(name: String, values: Array[Int]): ColumnarBatch =
    ofInputs(Vector(WideInput.ints(name, values)))

  /**
   * A batch that owns `inputs`. Copying builders copy the arrays; `owned*` builders keep the
   * caller's arrays under their own contract. The batch is empty of rows when every column has
   * length zero. At least one column is required.
   */
  private[scarlet] def ofInputs(inputs: Vector[WideInput]): ColumnarBatch =
    fromColumns(WideColumns(inputs))

  private[scarlet] def fromColumns(columns: WideColumns): ColumnarBatch =
    new ColumnarBatch(columns.columns)

  private[scarlet] def fromRows(
      rows: Vector[Row],
      schema: Vector[ColumnField],
  ): ColumnarBatch =
    val fields = rows.headOption.map(_.fields).getOrElse(schema)
    if fields.isEmpty then new ColumnarBatch(Vector.empty)
    else
      val buffers = fields.zipWithIndex.map { (field, ordinal) =>
        val cells = rows.map { row =>
          row.cells
            .lift(ordinal)
            .getOrElse(
              throw new IllegalArgumentException(
                s"column $ordinal outside width ${row.cells.size}",
              ),
            )
        }
        WideInput.ofCells(field, cells).toColumn
      }
      new ColumnarBatch(buffers)
