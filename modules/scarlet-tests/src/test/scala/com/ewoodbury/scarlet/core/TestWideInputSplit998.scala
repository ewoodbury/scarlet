package com.ewoodbury.scarlet.core

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * The `WideInput` split (998): `ofCells`, `fromBatch`, and the decimal/length validation helpers
 * moved to `WideInputCells` and `WideInputChecks` without behavior change. Pins the decimal
 * precision boundary that `WideInputChecks.decimalsFit` owns.
 */
class TestWideInputSplit998 extends AnyFlatSpec with Matchers:

  "the decimal validation" should "accept values at the precision boundary" in {
    WideInput
      .nullableDecimals("d", 4, 2, Array(9999L, -9999L), Array(true, true))
      .length shouldBe 2
    WideInput.decimalsFitDense(Array(9999L, -9999L, 0L), 4) shouldBe true
  }

  "the decimal validation" should "refuse values past the precision boundary" in {
    an[IllegalArgumentException] should be thrownBy
      WideInput.nullableDecimals("d", 4, 2, Array(10000L), Array(true))
    WideInput.decimalsFitDense(Array(10000L), 4) shouldBe false
  }

  "the decimal validation" should "ignore absent rows past the boundary" in {
    WideInput.nullableDecimals("d", 4, 2, Array(Long.MaxValue), Array(false)).length shouldBe 1
    WideInput.decimalsFitDense(Array(Long.MaxValue), 4) shouldBe false
  }

  "ofCells" should "keep nulls and refuse a wrong-kind cell" in {
    val input = WideInput.ofCells(
      ColumnField("id", ColumnKind.Int32),
      Vector(Cell.Int32(1), Cell.Null, Cell.Int32(-3)),
    )
    input.length shouldBe 3
    input.toColumn.cell(1) shouldBe Cell.Null
    input.toColumn.cell(2) shouldBe Cell.Int32(-3)
    an[IllegalArgumentException] should be thrownBy
      WideInput.ofCells(ColumnField("id", ColumnKind.Int32), Vector(Cell.Utf8("x")))
  }

end TestWideInputSplit998
