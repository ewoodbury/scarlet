package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.{DecimalColumn, Validity, WideDecimal}
import com.ewoodbury.scarlet.core.ColumnKind
import com.ewoodbury.scarlet.core.internal.DecimalRules

/** `WideDecimal.arithmetic` writes validity directly and does not rescan for precision. */
class TestWideDecimalArithmeticAlloc608 extends AnyFlatSpec with Matchers:

  private def decimals(
      precision: Int,
      scale: Int,
      values: Array[Long],
      present: Array[Boolean] = Array.empty,
  ): DecimalColumn =
    val validity =
      if present.isEmpty then Validity.allValid(values.length)
      else Validity.packed(present)
    DecimalColumn.of(precision, scale, values, validity, values.length)

  private def run(
      op: DecimalRules.Op,
      left: DecimalColumn,
      right: DecimalColumn,
      kind: ColumnKind,
  ): DecimalColumn =
    WideDecimal.arithmetic(left, right, kind, left.length, op) match
      case column: DecimalColumn => column
      case other => fail(s"expected a decimal column, got ${other.logicalType}")

  private def rows(column: DecimalColumn): Vector[Option[Long]] =
    (0 until column.length)
      .map(row => Option.when(column.isValid(row))(column.values(row)))
      .toVector

  "arithmetic" should "multiply all-present rows, across a validity word boundary" in {
    val left = decimals(2, 1, Array.tabulate(130)(row => (row % 5 + 1).toLong))
    val right = decimals(2, 1, Array.tabulate(130)(row => (row % 3 + 1).toLong))
    val product = run(DecimalRules.Op.Multiply, left, right, ColumnKind.Decimal(4, 2))
    product.length shouldBe 130
    rows(product) shouldBe
      (0 until 130).map(row => Some(((row % 5 + 1) * (row % 3 + 1)).toLong)).toVector
    (product.precision, product.scale) shouldBe ((4, 2))
  }

  it should "add all-present rows" in {
    val summed = run(
      DecimalRules.Op.AddCapped,
      decimals(4, 2, Array(150L, -200L, 0L)),
      decimals(4, 3, Array(125L, 50L, -1L)),
      ColumnKind.Decimal(6, 3),
    )
    rows(summed) shouldBe Vector(Some(1625L), Some(-1950L), Some(-1L))
  }

  it should "subtract with nulls on either side, across a validity word boundary" in {
    val leftPresent = Array.tabulate(130)(row => row % 4 != 0)
    val rightPresent = Array.tabulate(130)(row => row % 5 != 0)
    val left = decimals(4, 2, Array.tabulate(130)(row => (row % 10).toLong * 100L), leftPresent)
    val right = decimals(4, 3, Array.tabulate(130)(row => (row % 7).toLong), rightPresent)
    val difference = run(
      DecimalRules.Op.SubtractCapped,
      left,
      right,
      ColumnKind.Decimal(6, 3),
    )
    val expected = (0 until 130).map { row =>
      if leftPresent(row) && rightPresent(row) then Some((row % 10) * 1000L - (row % 7).toLong)
      else None
    }.toVector
    rows(difference) shouldBe expected
  }

  it should "keep a null row with an out-of-range stored value from refusing" in {
    val left = decimals(18, 0, Array(999999999999999999L, 10L), Array(false, true))
    val right = decimals(18, 0, Array(10L, 2L))
    val product = run(DecimalRules.Op.Multiply, left, right, ColumnKind.Decimal(18, 0))
    rows(product) shouldBe Vector(None, Some(20L))
  }

  it should "refuse a present result needing a 19th digit, on either path" in {
    val denseLeft = decimals(18, 0, Array(999999999999999999L))
    val denseRight = decimals(18, 0, Array(10L))
    an[IllegalArgumentException] should be thrownBy {
      run(DecimalRules.Op.Multiply, denseLeft, denseRight, ColumnKind.Decimal(18, 0))
    }
    val sparseRight = decimals(18, 0, Array(10L, 1L), Array(true, false))
    val sparseLeft = decimals(18, 0, Array(999999999999999999L, 1L))
    an[IllegalArgumentException] should be thrownBy {
      run(DecimalRules.Op.Multiply, sparseLeft, sparseRight, ColumnKind.Decimal(18, 0))
    }
  }

  it should "return no rows for empty input" in {
    val empty = run(
      DecimalRules.Op.AddCapped,
      decimals(4, 2, Array.emptyLongArray),
      decimals(4, 2, Array.emptyLongArray),
      ColumnKind.Decimal(5, 2),
    )
    empty.length shouldBe 0
  }
