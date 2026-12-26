package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.{DecimalColumn, Validity, WideDecimal}
import com.ewoodbury.scarlet.core.ColumnKind
import com.ewoodbury.scarlet.core.internal.DecimalRules

/**
 * The batch decimal kernel derives the result kind once and returns only the unscaled `Long` per
 * row. These tests pin the hoisted `DecimalRules.apply` / `WideDecimal.arithmetic` path: nulls,
 * scale alignment, negatives, overflow, the 19th-digit refusal, and divide-by-zero.
 */
class TestDecimalHoisted extends AnyFlatSpec with Matchers:

  private def decimals(precision: Int, scale: Int, values: Array[Long]): DecimalColumn =
    DecimalColumn.of(
      precision,
      scale,
      values,
      Validity.packed(values.map(_ => true)),
      values.length,
    )

  private def run(
      op: DecimalRules.Op,
      left: DecimalColumn,
      right: DecimalColumn,
      kind: ColumnKind,
  ): DecimalColumn =
    WideDecimal.arithmetic(left, right, kind, left.length, op) match
      case column: DecimalColumn => column
      case other => fail(s"expected a decimal column, got ${other.logicalType}")

  "resultKind" should "derive the batch kind once, matching the per-row forms" in {
    DecimalRules.resultKind(DecimalRules.Op.AddCapped, 4, 2, 4, 3) shouldBe
      Some(ColumnKind.Decimal(6, 3))
    DecimalRules.resultKind(DecimalRules.Op.SubtractCapped, 4, 2, 4, 3) shouldBe
      Some(ColumnKind.Decimal(6, 3))
    DecimalRules.resultKind(DecimalRules.Op.Multiply, 2, 1, 2, 1) shouldBe
      Some(ColumnKind.Decimal(4, 2))
    DecimalRules.resultKind(DecimalRules.Op.Divide, 4, 2, 4, 2) shouldBe
      Some(ColumnKind.Decimal(18, 4))
    DecimalRules.resultKind(DecimalRules.Op.Multiply, 18, 10, 18, 10) shouldBe empty
  }

  "apply" should "add and subtract after aligning scales, negatives included" in {
    DecimalRules.apply(DecimalRules.Op.AddCapped, 150L, 2, 125L, 3, 6, 3) shouldBe 1625L
    DecimalRules.apply(DecimalRules.Op.SubtractCapped, 500L, 2, 1250L, 3, 6, 3) shouldBe 3750L
    DecimalRules.apply(DecimalRules.Op.SubtractCapped, -150L, 2, 125L, 3, 6, 3) shouldBe -1625L
  }

  it should "multiply at the capped precision" in {
    DecimalRules.apply(DecimalRules.Op.Multiply, 15L, 1, 25L, 1, 4, 2) shouldBe 375L
    DecimalRules.apply(DecimalRules.Op.Multiply, -15L, 1, 25L, 1, 4, 2) shouldBe -375L
  }

  it should "divide half away from zero" in {
    DecimalRules.apply(DecimalRules.Op.Divide, 100L, 2, 3L, 0, 18, 4) shouldBe 3333L
    DecimalRules.apply(DecimalRules.Op.Divide, -100L, 2, 3L, 0, 18, 4) shouldBe -3333L
    an[IllegalArgumentException] should be thrownBy {
      DecimalRules.apply(DecimalRules.Op.Divide, 100L, 2, 0L, 0, 18, 4)
    }
  }

  it should "refuse a value needing a 19th digit" in {
    an[IllegalArgumentException] should be thrownBy {
      DecimalRules.apply(DecimalRules.Op.Multiply, 999999999999999999L, 0, 10L, 0, 18, 0)
    }
    an[IllegalArgumentException] should be thrownBy {
      DecimalRules.apply(DecimalRules.Op.AddCapped, 999999999999999999L, 0, 1L, 0, 18, 0)
    }
  }

  "arithmetic" should "keep nulls null and compute present rows" in {
    val left = decimals(4, 2, Array(150L, 0L))
    val right = DecimalColumn.of(
      4,
      3,
      Array(125L, 0L),
      Validity.packed(Array(true, false)),
      2,
    )
    val summed = run(DecimalRules.Op.AddCapped, left, right, ColumnKind.Decimal(6, 3))
    summed.values(0) shouldBe 1625L
    summed.isValid(0) shouldBe true
    summed.isValid(1) shouldBe false
  }

  "addFast and mulFast" should "accept only precision bounds that cannot overflow" in {
    DecimalRules.addFast(17, 0, 17, 0, 18, 0) shouldBe true
    DecimalRules.addFast(18, 0, 17, 0, 18, 0) shouldBe false
    DecimalRules.addFast(16, 0, 16, 1, 18, 1) shouldBe true
    DecimalRules.addFast(16, 0, 16, 1, 18, 0) shouldBe false
    DecimalRules.addFast(17, 0, 17, 0, 17, 0) shouldBe false
    DecimalRules.mulFast(9, 8) shouldBe true
    DecimalRules.mulFast(9, 9) shouldBe false
  }

  "arithmetic" should "use the all-present fast paths at the precision boundary" in {
    val left = decimals(17, 0, Array(99999999999999999L, -99999999999999999L))
    val right = decimals(17, 0, Array(1L, 99999999999999999L))
    val summed = run(DecimalRules.Op.AddCapped, left, right, ColumnKind.Decimal(18, 0))
    summed.values.toVector shouldBe Vector(100000000000000000L, 0L)
    val multiplied = run(
      DecimalRules.Op.Multiply,
      decimals(9, 0, Array(999999999L)),
      decimals(8, 0, Array(99999999L)),
      ColumnKind.Decimal(17, 0),
    )
    multiplied.values(0) shouldBe 99999998900000001L
  }

  it should "refuse when the declared kind disagrees with the derived kind" in {
    val left = decimals(2, 1, Array(15L))
    val right = decimals(2, 1, Array(25L))
    an[IllegalArgumentException] should be thrownBy {
      run(DecimalRules.Op.Multiply, left, right, ColumnKind.Decimal(5, 2))
    }
  }
