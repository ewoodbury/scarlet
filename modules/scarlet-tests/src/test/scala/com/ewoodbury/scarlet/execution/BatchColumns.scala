package com.ewoodbury.scarlet.execution

import org.scalatest.Assertions

import com.ewoodbury.scarlet.columnar.internal.*

/** Typed column accessors shared by the columnar and execution suites. */
object BatchColumns extends Assertions:

  def column[C](batch: ColumnBatch, ordinal: Int)(pick: PartialFunction[Column, C]): C =
    batch.columns
      .lift(ordinal)
      .collect(pick)
      .getOrElse(
        throw new IllegalArgumentException(s"unexpected column at $ordinal: ${batch.columns}"),
      )

  def int32(batch: ColumnBatch, ordinal: Int): Int32Column =
    batch.columns.lift(ordinal) match
      case Some(column: Int32Column) => column
      case other => fail(s"expected Int32 at $ordinal, got $other")

  def int64(batch: ColumnBatch, ordinal: Int): Int64Column =
    batch.columns.lift(ordinal) match
      case Some(column: Int64Column) => column
      case other => fail(s"expected Int64 at $ordinal, got $other")

  /** A batch over `columns`, taking the row count from the first column. */
  def batch(columns: Vector[Column]): ColumnBatch =
    val width = columns.headOption.map(_.length).getOrElse(0)
    new ColumnBatch(columns.map(_.logicalType), columns, width)

  /** A one-column batch. */
  def single(column: Column): ColumnBatch =
    new ColumnBatch(Vector(column.logicalType), Vector(column), column.length)

  /** An `Int32` column; an empty `present` means every row is valid. */
  def int32(values: Array[Int], present: Array[Boolean] = Array.empty): Int32Column =
    val flags = if present.isEmpty then Array.fill(values.length)(true) else present
    Int32Column.of(values, Validity.pack(values.length, row => flags(row)), values.length)

  def int64(values: Array[Long], present: Array[Boolean]): Int64Column =
    Int64Column.of(values, Validity.pack(values.length, row => present(row)), values.length)

  def dates(values: Array[Int], present: Array[Boolean]): DateColumn =
    DateColumn.of(values, Validity.pack(values.length, row => present(row)), values.length)

  def timestamps(values: Array[Long], present: Array[Boolean]): TimestampColumn =
    TimestampColumn.of(values, Validity.pack(values.length, row => present(row)), values.length)

  def times(values: Array[Long], present: Array[Boolean]): TimeColumn =
    TimeColumn.of(values, Validity.pack(values.length, row => present(row)), values.length)
