package com.ewoodbury.scarlet.columnar
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.{CompareOp, DecimalRules}

/**
 * Decimal compare follows [[DecimalRules]] for equal scales, a constant side, and two varying
 * sides, including nulls. Bool gather stores a non-zero byte as 1 and leaves a null slot zero.
 */
class TestWideDecimalCompare extends AnyFlatSpec with Matchers:

  private val ops: Vector[CompareOp] = Vector(
    CompareOp.Gt,
    CompareOp.Ge,
    CompareOp.Lt,
    CompareOp.Le,
    CompareOp.Eq,
    CompareOp.Ne,
  )

  "decimal compare" should "match DecimalRules for a scaled column against a constant" in {
    val left = Array[Long](-250L, -100L, 0L, 100L, 150L, 1100L, 2000L)
    val right = Array.fill(left.length)(11L)
    check(left, 2, all(left.length), right, 0, all(right.length))
  }

  it should "match DecimalRules when the left side is the constant" in {
    val left = Array.fill(5)(100L)
    val right = Array[Long](0L, 1L, 2L, 10L, -3L)
    check(left, 2, all(left.length), right, 0, all(right.length))
  }

  it should "match DecimalRules when both decimal sides vary" in {
    val left = Array[Long](10L, 25L, -40L, 25L, 0L)
    val right = Array[Long](1L, 25L, -4L, 3L, 0L)
    check(left, 1, all(left.length), right, 2, all(right.length))
  }

  it should "match DecimalRules for equal scales and keep nulls" in {
    val left = Array[Long](5L, -2L, 7L, 7L, 0L)
    val right = Array[Long](5L, -3L, 8L, 7L, 1L)
    val leftOn = Array(true, true, false, true, true)
    val rightOn = Array(true, true, true, false, true)
    check(left, 2, leftOn, right, 2, rightOn)
  }

  it should "keep a null when only one scaled side is present" in {
    val left = Array[Long](100L, 100L, 100L)
    val right = Array.fill(3)(1L)
    check(left, 2, Array(true, false, true), right, 0, all(3))
  }

  it should "return an empty bool column for an empty input" in {
    val empty = Array.empty[Long]
    val flags = WideDecimal.compare(
      column(empty, 2, Array.empty[Boolean]),
      column(empty, 0, Array.empty[Boolean]),
      CompareOp.Eq,
      0,
    )
    flags.length shouldBe 0
  }

  it should "refuse a pattern compare on a present decimal" in {
    val thrown = intercept[IllegalArgumentException] {
      val _ = WideDecimal.compare(
        column(Array[Long](100L), 2, Array(true)),
        column(Array[Long](1L), 0, Array(true)),
        CompareOp.Like,
        1,
      )
    }
    thrown.getMessage shouldBe "a pattern is not ordered"
  }

  it should "refuse a product that needs a 19th digit" in {
    val thrown = intercept[IllegalArgumentException] {
      val _ = WideDecimal.compare(
        column(Array[Long](999_999_999_999_999_999L), 0, Array(true)),
        column(Array[Long](1L), 1, Array(true)),
        CompareOp.Ge,
        1,
      )
    }
    thrown.getMessage shouldBe s"decimal value does not fit precision ${DecimalRules.MaxPrecision}"
  }

  "bool gather" should "normalize a non-zero byte and keep a null slot zero" in {
    val source = BoolColumn.of(
      Array[Byte](0, 2, 9, 1),
      Validity.pack(4, row => row != 2),
      4,
    )
    val gathered = ColumnBatches.gather(source, Array(1, 2, 3, 0), count = 4, capacity = 6)
    gathered match
      case column: BoolColumn =>
        column.length shouldBe 4
        column.values.length shouldBe 6
        column.values(0) shouldBe 1.toByte
        column.isValid(0) shouldBe true
        column.values(1) shouldBe 0.toByte
        column.isValid(1) shouldBe false
        column.values(2) shouldBe 1.toByte
        column.isValid(2) shouldBe true
        column.values(3) shouldBe 0.toByte
        column.isValid(3) shouldBe true
      case other => fail(s"expected Bool, got $other")
  }

  it should "normalize an all-present bool gather" in {
    val source = BoolColumn.of(Array[Byte](2, 0, 1, 4), Validity.allValid(4), 4)
    val gathered = ColumnBatches.gather(source, Array(3, 1, 0), count = 3, capacity = 3)
    gathered match
      case column: BoolColumn =>
        column.values(0) shouldBe 1.toByte
        column.values(1) shouldBe 0.toByte
        column.values(2) shouldBe 1.toByte
        column.isValid(0) shouldBe true
        column.isValid(1) shouldBe true
        column.isValid(2) shouldBe true
      case other => fail(s"expected Bool, got $other")
  }

  private def check(
      left: Array[Long],
      leftScale: Int,
      leftOn: Array[Boolean],
      right: Array[Long],
      rightScale: Int,
      rightOn: Array[Boolean],
  ): Unit =
    ops.foreach { op =>
      val flags = WideDecimal.compare(
        column(left, leftScale, leftOn),
        column(right, rightScale, rightOn),
        op,
        left.length,
      )
      flags match
        case out: BoolColumn =>
          out.length shouldBe left.length
          (0 until left.length).foreach { row =>
            if leftOn(row) && rightOn(row) then
              out.isValid(row) shouldBe true
              val order = DecimalRules.compare(left(row), leftScale, right(row), rightScale)
              val bit: Byte = if CompareOp.signed(op, order) then 1.toByte else 0.toByte
              out.values(row) shouldBe bit
            else
              out.isValid(row) shouldBe false
              out.values(row) shouldBe 0.toByte
          }
        case other => fail(s"expected Bool, got $other")
    }

  private def column(
      values: Array[Long],
      scale: Int,
      present: Array[Boolean],
  ): DecimalColumn =
    DecimalColumn.of(18, scale, values, Validity.packed(present), values.length)

  private def all(length: Int): Array[Boolean] = Array.fill(length)(true)
