package com.ewoodbury.scarlet.api

import com.ewoodbury.scarlet.core.{BinaryBytes, Cell, ColumnField, ColumnarBatch, WideInput}

/** One named column of a [[Table]]. Copying factories copy the caller's arrays. */
final class Column private[scarlet] (private[scarlet] val input: WideInput):
  def name: String = input.name

object Column:

  def int32(name: String, values: Array[Int]): Column =
    new Column(WideInput.ints(name, values))

  def nullableInt32(name: String, values: Array[Int], present: Array[Boolean]): Column =
    new Column(WideInput.nullableInts(name, values, present))

  def int64(name: String, values: Array[Long]): Column =
    new Column(WideInput.longs(name, values))

  def nullableInt64(name: String, values: Array[Long], present: Array[Boolean]): Column =
    new Column(WideInput.nullableLongs(name, values, present))

  def float64(name: String, values: Array[Double]): Column =
    new Column(WideInput.doubles(name, values))

  def nullableFloat64(name: String, values: Array[Double], present: Array[Boolean]): Column =
    new Column(WideInput.nullableDoubles(name, values, present))

  def float32(name: String, values: Array[Float]): Column =
    new Column(WideInput.floats(name, values))

  def nullableFloat32(name: String, values: Array[Float], present: Array[Boolean]): Column =
    new Column(WideInput.nullableFloats(name, values, present))

  def bool(name: String, values: Array[Boolean]): Column =
    new Column(WideInput.bools(name, values))

  def nullableBool(name: String, values: Array[Boolean], present: Array[Boolean]): Column =
    new Column(WideInput.nullableBools(name, values, present))

  def utf8(name: String, values: Array[String]): Column =
    new Column(WideInput.strings(name, values))

  def nullableUtf8(name: String, values: Array[String], present: Array[Boolean]): Column =
    new Column(WideInput.nullableStrings(name, values, present))

  def decimal(name: String, precision: Int, scale: Int, values: Array[Long]): Column =
    new Column(WideInput.decimals(name, precision, scale, values))

  def nullableDecimal(
      name: String,
      precision: Int,
      scale: Int,
      values: Array[Long],
      present: Array[Boolean],
  ): Column =
    new Column(WideInput.nullableDecimals(name, precision, scale, values, present))

  def date(name: String, values: Array[Int]): Column =
    new Column(WideInput.dates(name, values))

  def nullableDate(name: String, values: Array[Int], present: Array[Boolean]): Column =
    new Column(WideInput.nullableDates(name, values, present))

  def timestamp(name: String, values: Array[Long]): Column =
    new Column(WideInput.timestamps(name, values))

  def nullableTimestamp(name: String, values: Array[Long], present: Array[Boolean]): Column =
    new Column(WideInput.nullableTimestamps(name, values, present))

  def time(name: String, values: Array[Long]): Column =
    new Column(WideInput.times(name, values))

  def nullableTime(name: String, values: Array[Long], present: Array[Boolean]): Column =
    new Column(WideInput.nullableTimes(name, values, present))

  def binary(name: String, values: Array[BinaryBytes]): Column =
    new Column(WideInput.binaries(name, values))

  def nullableBinary(
      name: String,
      values: Array[BinaryBytes],
      present: Array[Boolean],
  ): Column =
    new Column(WideInput.nullableBinaries(name, values, present))

  def uuid(name: String, msbs: Array[Long], lsbs: Array[Long]): Column =
    new Column(WideInput.uuids(name, msbs, lsbs))

  def nullableUuid(
      name: String,
      msbs: Array[Long],
      lsbs: Array[Long],
      present: Array[Boolean],
  ): Column =
    new Column(WideInput.nullableUuids(name, msbs, lsbs, present))

  /** A column of `cells` of `field`'s kind. A null cell is absent; any other kind refuses. */
  private[scarlet] def ofCells(field: ColumnField, cells: Vector[Cell]): Column =
    new Column(WideInput.ofCells(field, cells))

  /**
   * One batch whose columns are `columns`, in order. Copying factories copy the caller's arrays.
   */
  def batch(columns: Vector[Column]): ColumnarBatch =
    ColumnarBatch.ofInputs(columns.map(_.input))

  /**
   * The public view of an internal column iterator. Callers see [[Column]] values. The raw
   * iterator is closed with this one.
   */
  private[scarlet] def batches(
      raw: Iterator[Vector[WideInput]] & AutoCloseable,
  ): Iterator[Vector[Column]] & AutoCloseable =
    new BatchIterator(raw)

  private final class BatchIterator(raw: Iterator[Vector[WideInput]] & AutoCloseable)
      extends Iterator[Vector[Column]]
      with AutoCloseable:
    def hasNext: Boolean = raw.hasNext
    def next(): Vector[Column] = raw.next().map(input => new Column(input))
    def close(): Unit = raw.close()
