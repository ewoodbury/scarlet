package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.ColumnLiteral

class TestWideMembersInList extends AnyFlatSpec with Matchers:

  private def ints(values: Array[Int]): ColumnBatch =
    new ColumnBatch(
      Vector(LogicalType.Int32),
      Vector(Int32Column.of(values, Validity.allValid(values.length), values.length)),
      values.length,
    )

  private def doubles(values: Array[Double]): ColumnBatch =
    new ColumnBatch(
      Vector(LogicalType.Float64),
      Vector(Float64Column.of(values, Validity.allValid(values.length), values.length)),
      values.length,
    )

  private def keptInts(batch: ColumnBatch): Vector[Int] =
    batch.columns.headOption match
      case Some(column: Int32Column) => column.values.take(batch.length).toVector
      case other => fail(s"expected Int32Column, got $other")

  private def keptDoubles(batch: ColumnBatch): Vector[Double] =
    batch.columns.headOption match
      case Some(column: Float64Column) => column.values.take(batch.length).toVector
      case other => fail(s"expected Float64Column, got $other")

  "WideMembers.filter" should "resolve a long int list once and keep matches in order" in {
    val batch = ints(Array(9, 1, 5, 2, 8, 3, 7, 4, 6, 10))
    val filtered = WideMembers.filter(batch, 0, ColumnLiteral.Int32s(Vector(1, 2, 3, 4, 5, 6)))
    keptInts(filtered) shouldBe Vector(1, 5, 2, 3, 4, 6)
  }

  it should "keep a NaN out and match -0.0 against 0.0 in the set path" in {
    val batch = doubles(Array(Double.NaN, -0.0, 1.5, 0.0, 2.5, 3.5, 4.5, 5.5))
    val filtered =
      WideMembers.filter(
        batch,
        0,
        ColumnLiteral.Float64s(Vector(0.0, 1.5, 2.5, 3.5, 4.5, Double.NaN)),
      )
    keptDoubles(filtered) shouldBe Vector(-0.0, 1.5, 0.0, 2.5, 3.5, 4.5)
  }

  it should "keep nothing for an empty list" in {
    val batch = ints(Array(1, 2, 3))
    WideMembers.filter(batch, 0, ColumnLiteral.Int32s(Vector.empty)).length shouldBe 0
  }
