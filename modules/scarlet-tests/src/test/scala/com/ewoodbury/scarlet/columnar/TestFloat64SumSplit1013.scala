package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.columnar.internal.Float64Pipeline
import com.ewoodbury.scarlet.columnar.internal.Float64SumPipeline

/**
 * Pins the sum kernels moved from `Float64Pipeline` into `Float64SumPipeline` (1013): forwarding
 * entry points and direct entry points agree, accumulation order and NULL handling are unchanged,
 * and null slots never reach a predicate or mapper.
 */
final class TestFloat64SumSplit1013 extends AnyFlatSpec with ColumnKernelFixture:

  private val batch = nullableFloats(
    Array(2.5, 42.0, -1.5, 0.5, 4.0),
    Array(true, false, true, true, true),
  )

  "sumFF" should "sum only rows passing both filters" in {
    Float64Pipeline.sumFF(batch, _ > 0.0, _ < 3.0) shouldBe 3.0
    Float64SumPipeline.sumFF(batch, _ > 0.0, _ < 3.0) shouldBe 3.0
  }

  "sumPF and sumFP" should "apply maps before and after filters" in {
    Float64Pipeline.sumPF(batch, _ + 1.0, _ > 0.0) shouldBe 10.0
    Float64Pipeline.sumFP(batch, _ > 0.0, _ * 2.0) shouldBe 14.0
  }

  "sumPP" should "apply both maps and sum every present row" in {
    Float64Pipeline.sumPP(batch, _ * 2.0, _ + 1.0) shouldBe 15.0
  }

  "sumFFF" should "apply three filters" in {
    Float64Pipeline.sumFFF(batch, _ > 0.0, _ < 3.0, _ > 0.4) shouldBe 3.0
  }

  "sumPPPP" should "apply four maps in order" in {
    Float64Pipeline.sumPPPP(batch, _ + 1.0, _ * 2.0, _ + 0.5, _ - 1.0) shouldBe 17.0
    Float64SumPipeline.sumPPPP(batch, _ + 1.0, _ * 2.0, _ + 0.5, _ - 1.0) shouldBe 17.0
  }

  "sumFiltered and sumProjected" should "match the single-step forms" in {
    Float64Pipeline.sumFiltered(batch, _ > 0.0) shouldBe 7.0
    Float64Pipeline.sumProjected(batch, _ * 2.0) shouldBe 11.0
  }

  "an all-null batch" should "sum to zero without calling a predicate or mapper" in {
    val empty = nullableFloats(Array(42.0), Array(false))
    Float64Pipeline.sumFF(
      empty,
      _ => throw new IllegalStateException("predicate saw a null"),
      _ > 0.0,
    ) shouldBe 0.0
    Float64Pipeline.sumProjected(
      empty,
      _ => throw new IllegalStateException("mapper saw a null"),
    ) shouldBe 0.0
  }

end TestFloat64SumSplit1013
