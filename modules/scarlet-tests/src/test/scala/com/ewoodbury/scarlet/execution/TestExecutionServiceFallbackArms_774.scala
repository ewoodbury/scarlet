package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*

/**
 * Assignment 774: the shared `actOrFallback` / `rowSum` shells keep the typed actions agreeing
 * across partitions.
 */
class TestExecutionServiceFallbackArms_774 extends AnyFlatSpec with Matchers:

  private val service = new DefaultExecutionService()

  "sumInt, sumLong, sumDouble, and sumFloat" should "fold every partition" in {
    val ints = DatasetPlans.fromIterable(Seq(1, 2, 3, 4), 2).plan
    val longs = DatasetPlans.fromIterable(Seq(1L, 2L, 3L, 4L), 2).plan
    val doubles = DatasetPlans.fromIterable(Seq(1.0, 2.0, 3.0, 4.0), 2).plan
    val floats = DatasetPlans.fromIterable(Seq(1.0f, 2.0f, 3.0f, 4.0f), 2).plan

    service.sumInt(ints) shouldBe 10L
    service.sumLong(longs) shouldBe 10L
    service.sumDouble(doubles) shouldBe 10.0
    service.sumFloat(floats) shouldBe 10.0f
  }

  it should "agree on empty plans" in {
    service.sumInt(DatasetPlans.fromIterable(Seq.empty[Int], 1).plan) shouldBe 0L
    service.sumLong(DatasetPlans.fromIterable(Seq.empty[Long], 1).plan) shouldBe 0L
    service.sumDouble(DatasetPlans.fromIterable(Seq.empty[Double], 1).plan) shouldBe 0.0
    service.sumFloat(DatasetPlans.fromIterable(Seq.empty[Float], 1).plan) shouldBe 0.0f
  }

  "execute, count, and take" should "run through the shared fallback shell" in {
    val plan = DatasetPlans.fromIterable(Seq(1, 2, 3, 4), 2).plan
    service.execute(plan) shouldBe Seq(1, 2, 3, 4)
    service.count(plan) shouldBe 4L
    service.take(plan, 2) shouldBe Seq(1, 2)
    service.take(plan, 0) shouldBe Seq.empty[Int]
  }
