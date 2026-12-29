package com.ewoodbury.scarlet.core

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.internal.{DecimalRules, WideInput}

/** The one-pass checks of a decimal column agree with a check of each value. */
class TestDecimalBits extends AnyFlatSpec with Matchers:

  private val edges = Vector(0L, 1L, 63L, 64L, 98L, 99L, 100L, 127L, 128L, 999L, Long.MaxValue)
  private val signed = edges ++ edges.map(-_) :+ Long.MinValue

  "DecimalRules.bitsOf" should "hold the bits of the first rows only" in {
    (0 to 9).foreach { rows =>
      val values = Array.tabulate(12)(row => if row < rows then 1L << row else -1L)
      DecimalRules.bitsOf(values, rows) shouldBe (1L << rows) - 1L
    }
  }

  "a dense precision check" should "refuse a value at the limit wherever it is" in {
    for
      length <- 1 to 9
      at <- 0 until length
      value <- signed
      other <- Vector(0L, 35L, 64L, -35L)
    do
      val values = Array.fill(length)(other)
      values(at) = value
      withClue(s"$value at $at of $length beside $other: ") {
        WideInput.decimalsFitDense(values, 2) shouldBe (value > -100L && value < 100L)
      }
  }
