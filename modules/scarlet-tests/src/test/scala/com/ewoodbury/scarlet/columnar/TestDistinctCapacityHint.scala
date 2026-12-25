package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.{ColumnHash, DistinctKernel}

/** Capacity hints stay within the largest positive table `nextPowerOfTwo` can size. */
final class TestDistinctCapacityHint extends AnyFlatSpec with Matchers:

  "a distinct capacity hint" should "stay at or below 2^30 and size a positive table" in {
    val cap = DistinctKernel.maxSetCapacity
    cap shouldBe (1 << 30)
    DistinctKernel.capacityHint(0) shouldBe 1
    DistinctKernel.capacityHint(10) shouldBe 16
    DistinctKernel.capacityHint(Int.MaxValue) shouldBe cap
    DistinctKernel.capacityHintForTotal(0L) shouldBe 0
    DistinctKernel.capacityHintForTotal(10L) shouldBe 15
    DistinctKernel.capacityHintForTotal(1L << 30) shouldBe cap
    DistinctKernel.capacityHintForTotal(Int.MaxValue.toLong) shouldBe cap
    DistinctKernel.capacityHintForTotal(Long.MaxValue) shouldBe cap
    ColumnHash.nextPowerOfTwo(DistinctKernel.capacityHint(Int.MaxValue)) should be > 0
    ColumnHash.nextPowerOfTwo(DistinctKernel.capacityHintForTotal(Long.MaxValue)) should be > 0
  }
