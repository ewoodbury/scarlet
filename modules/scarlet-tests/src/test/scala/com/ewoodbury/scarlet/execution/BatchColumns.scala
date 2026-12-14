package com.ewoodbury.scarlet.execution

import org.scalatest.Assertions

import com.ewoodbury.scarlet.columnar.{Column, ColumnBatch, Int32Column, Int64Column}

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
