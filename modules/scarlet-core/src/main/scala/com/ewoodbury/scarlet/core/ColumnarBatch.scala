package com.ewoodbury.scarlet.core

import java.lang.invoke.{MethodHandle, MethodHandles, MethodType}

import scala.annotation.publicInBinary

/**
 * A read-only columnar view of one result partition of wide rows.
 *
 * The batch exposes its schema ([[fields]]), row count ([[rowCount]]), and per-column typed arrays
 * plus a presence array. Every accessor returns a copy of the batch's own storage; the caller may
 * modify the returned array. Values at a clear presence bit are placeholders and must be ignored.
 *
 * A batch with a decimal column returns the unscaled `Long` values from [[longs]]; the column's
 * `ColumnField.kind` is `ColumnKind.Decimal(precision, scale)`. A date column returns days since
 * 1970-01-01 from [[dates]]. A timestamp column returns microseconds since 1970-01-01T00:00:00
 * from [[timestamps]] and carries no zone. A time column returns microseconds since midnight from
 * [[times]]. A binary column returns immutable [[BinaryBytes]] values from [[binaries]]. A uuid
 * column returns the two long halves from [[uuidMsbs]] and [[uuidLsbs]].
 */
final class ColumnarBatch private (private val stored: Vector[WideColumn]):

  /** The schema of this batch, in column order. */
  val fields: Vector[ColumnField] = stored.map(_.field)

  /** Number of rows in this batch; package-visible alias for [[rowCount]]. */
  private[scarlet] val length: Int = stored.headOption.map(_.length).getOrElse(0)

  /** Number of rows in this batch. */
  def rowCount: Int = length

  /** Number of columns in this batch. */
  def columnCount: Int = stored.length

  /** A copy of the `Int32` values of a column. */
  def ints(ordinal: Int): Array[Int] = column(ordinal) match
    case found: WideInt32 => copyOf(found.values)
    case other => mismatch(ordinal, other, "Int32")

  /** A copy of the `Int64` or `Decimal` values of a column; decimal values are unscaled. */
  def longs(ordinal: Int): Array[Long] = column(ordinal) match
    case found: WideInt64 => copyOf(found.values)
    case other => mismatch(ordinal, other, "Int64 or Decimal")

  /** A copy of the `Float64` values of a column. */
  def doubles(ordinal: Int): Array[Double] = column(ordinal) match
    case found: WideFloat64 => copyOf(found.values)
    case other => mismatch(ordinal, other, "Float64")

  /** A copy of the `Float32` values of a column. */
  def floats(ordinal: Int): Array[Float] = column(ordinal) match
    case found: WideFloat32 => copyOf(found.values)
    case other => mismatch(ordinal, other, "Float32")

  /** A copy of the `Bool` values of a column. */
  def bools(ordinal: Int): Array[Boolean] = column(ordinal) match
    case found: WideBool => copyOf(found.values)
    case other => mismatch(ordinal, other, "Bool")

  /** A copy of the `Utf8` values of a column. */
  def strings(ordinal: Int): Array[String] = column(ordinal) match
    case found: WideUtf8 => copyOf(found.values)
    case other => mismatch(ordinal, other, "Utf8")

  /** A copy of the `Date` values of a column: days since 1970-01-01. */
  def dates(ordinal: Int): Array[Int] = column(ordinal) match
    case found: WideDate => copyOf(found.values)
    case other => mismatch(ordinal, other, "Date")

  /** A copy of the `Timestamp` values of a column: microseconds since 1970-01-01T00:00:00. */
  def timestamps(ordinal: Int): Array[Long] = column(ordinal) match
    case found: WideTimestamp => copyOf(found.values)
    case other => mismatch(ordinal, other, "Timestamp")

  /** A copy of the `Time` values of a column: microseconds since midnight. */
  def times(ordinal: Int): Array[Long] = column(ordinal) match
    case found: WideTime => copyOf(found.values)
    case other => mismatch(ordinal, other, "Time")

  /** A copy of the `Binary` values of a column. The values are immutable. */
  def binaries(ordinal: Int): Array[BinaryBytes] = column(ordinal) match
    case found: WideBinary => copyOf(found.values)
    case other => mismatch(ordinal, other, "Binary")

  /** A copy of the most significant longs of a `Uuid` column. */
  def uuidMsbs(ordinal: Int): Array[Long] = column(ordinal) match
    case found: WideUuid => copyOf(found.msbs)
    case other => mismatch(ordinal, other, "Uuid")

  /** A copy of the least significant longs of a `Uuid` column. */
  def uuidLsbs(ordinal: Int): Array[Long] = column(ordinal) match
    case found: WideUuid => copyOf(found.lssbs)
    case other => mismatch(ordinal, other, "Uuid")

  /** A copy of the presence bitmap of any column; `true` means present and `false` means null. */
  def presence(ordinal: Int): Array[Boolean] = column(ordinal) match
    case found: WideInt32 => copyOf(found.present)
    case found: WideInt64 => copyOf(found.present)
    case found: WideFloat64 => copyOf(found.present)
    case found: WideFloat32 => copyOf(found.present)
    case found: WideBool => copyOf(found.present)
    case found: WideUtf8 => copyOf(found.present)
    case found: WideDate => copyOf(found.present)
    case found: WideTimestamp => copyOf(found.present)
    case found: WideTime => copyOf(found.present)
    case found: WideBinary => copyOf(found.present)
    case found: WideUuid => copyOf(found.present)

  private def copyOf[A](values: Array[A]): Array[A] =
    values.clone()

  private def column(ordinal: Int): WideColumn =
    stored.lift(ordinal) match
      case Some(found) => found
      case None =>
        throw new IllegalArgumentException(s"column $ordinal outside width ${stored.size}")

  private def mismatch(ordinal: Int, found: WideColumn, expected: String): Nothing =
    throw new IllegalArgumentException(
      s"column $ordinal is ${found.field.kind}, expected $expected",
    )

object ColumnarBatch:

  /** A one-column Int32 batch. Copying: the caller's array is not retained. */
  def ofInt32(name: String, values: Array[Int]): ColumnarBatch =
    BatchAccess.ofInputs(Vector(WideInput.ints(name, values)))

  /**
   * A batch that owns `inputs`. Copying builders copy the arrays; `owned*` builders keep the
   * caller's arrays under their own contract. The batch is empty of rows when every column has
   * length zero. At least one column is required.
   */
  private[scarlet] inline def ofInputs(inputs: Vector[WideInput]): ColumnarBatch =
    BatchAccess.ofInputs(inputs)

  private[scarlet] inline def fromColumns(columns: WideColumns): ColumnarBatch =
    BatchAccess.fromColumns(columns)

  private[scarlet] inline def fromRows(
      rows: Vector[Row],
      schema: Vector[ColumnField],
  ): ColumnarBatch =
    BatchAccess.fromRows(rows, schema)

/** Internal factories and raw column access for the core package. */
@publicInBinary private[scarlet] object BatchAccess:

  private val ctor: MethodHandle =
    MethodHandles
      .privateLookupIn(classOf[ColumnarBatch], MethodHandles.lookup())
      .findConstructor(
        classOf[ColumnarBatch],
        MethodType.methodType(java.lang.Void.TYPE, classOf[Vector[?]]),
      )

  private val columnHandle: MethodHandle =
    MethodHandles
      .privateLookupIn(classOf[ColumnarBatch], MethodHandles.lookup())
      .findVirtual(
        classOf[ColumnarBatch],
        "column",
        MethodType.methodType(classOf[WideColumn], java.lang.Integer.TYPE),
      )

  def create(buffers: Vector[WideColumn]): ColumnarBatch =
    ctor.invoke(buffers) match
      case found: ColumnarBatch => found
      case _ => throw new IllegalStateException("ColumnarBatch constructor returned another type")

  def ofInputs(inputs: Vector[WideInput]): ColumnarBatch =
    fromColumns(WideColumns(inputs))

  def fromColumns(columns: WideColumns): ColumnarBatch =
    create(columns.columns)

  def fromRows(rows: Vector[Row], schema: Vector[ColumnField]): ColumnarBatch =
    val fields = rows.headOption.map(_.fields).getOrElse(schema)
    if fields.isEmpty then create(Vector.empty)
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
      create(buffers)

  def column(batch: ColumnarBatch, ordinal: Int): WideColumn =
    columnHandle.invoke(batch, Integer.valueOf(ordinal)) match
      case found: WideColumn => found
      case _ => throw new IllegalStateException("ColumnarBatch is missing its column")
