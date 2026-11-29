package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/**
 * Pins the time gate in [[BenchSlice.overBudget]]: fail only above both three times the budget and
 * the budget plus one millisecond.
 *
 * Same-tree CI runs drift up to 2.7x on a median of five, so a tighter relative bound flakes. The
 * floor keeps sub-millisecond plans, where the runner clock resolves at roughly a millisecond, off
 * the noise path. A single inverted clause would ship silently, so the truth table is pinned.
 */
class TestBenchSliceGate extends AnyFlatSpec with Matchers:

  private def budgeted(limit: Double): Some[Map[String, Double]] = Some(Map("case-a" -> limit))

  private def failed(medianMs: Double, budget: Option[Map[String, Double]]): Boolean =
    BenchSlice.overBudget("case-a", medianMs, budget).isDefined

  "the relative bound" should "let a 2.9x median through a one millisecond budget" in {
    failed(2.95, budgeted(1.0)) shouldBe false
  }

  it should "fail a median above three times a multi-millisecond budget" in {
    failed(3.05, budgeted(1.0)) shouldBe true
  }

  it should "keep the relative bound dominant above one millisecond" in {
    failed(5.0, budgeted(2.0)) shouldBe false
  }

  "the floor" should "hold below the relative bound on sub-millisecond budgets" in {
    failed(1.3, budgeted(0.4)) shouldBe false
  }

  it should "fail a sub-millisecond plan pushed past one millisecond of drift" in {
    failed(1.45, budgeted(0.4)) shouldBe true
  }

  "the gate" should "stay open when no budget file is loaded" in {
    failed(1000.0, None) shouldBe false
  }

  it should "fail a case the budget file does not name" in {
    failed(0.001, Some(Map("other" -> 1.0))) shouldBe true
  }
