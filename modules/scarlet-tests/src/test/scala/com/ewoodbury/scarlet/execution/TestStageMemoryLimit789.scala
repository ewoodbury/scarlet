package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.api.{Dataset, TestDatasetSupport}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, Partition, Plan}
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/**
 * Assignment 789: the row-path cogroup, repartition, and distinct stages in `StageExecutor`
 * reserve their copied inputs (and, for cogroup, the grouped maps) against the query's memory
 * account, so a `memoryLimitBytes` limit fails with [[MemoryLimitExceededException]] instead of
 * holding the copies outside the limit. With no limit, results and order stay as before.
 */
class TestStageMemoryLimit789 extends AnyFlatSpec with Matchers {
  private val toDataset: [T] => (seq: Seq[T]) => Dataset[T] = [T] =>
    (seq: Seq[T]) => DatasetPlans(Plan.Source(Seq(Partition(seq))))

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def nullKey: Option[String] = null

  private val tiny = QueryOptions(memoryLimitBytes = Some(1L))
  private val generous = QueryOptions(memoryLimitBytes = Some(1_000_000L))

  private def cogroupResult(
      options: QueryOptions = QueryOptions(),
  ): Map[String, (Iterable[Int], Iterable[Int])] = {
    ScarletRuntime.get.shuffle.clear()
    val left = toDataset(Seq("a" -> 1, "b" -> 2, "a" -> 3))
    val right = toDataset(Seq("a" -> 10, "c" -> 30))
    TestDatasetSupport.cogroup(left, right).collect(options).toMap
  }

  "cogroup" should "match today's behavior with no limit" in {
    val result = cogroupResult()
    result should have size 3
    result("a")._1 should contain theSameElementsAs Seq(1, 3)
    result("a")._2 should contain theSameElementsAs Seq(10)
    result("b")._1 should contain theSameElementsAs Seq(2)
    result("b")._2 shouldBe empty
    result("c")._1 shouldBe empty
    result("c")._2 should contain theSameElementsAs Seq(30)
  }

  it should "fail with a one-byte limit and succeed under a generous one" in {
    val thrown = intercept[MemoryLimitExceededException] { cogroupResult(tiny) }
    thrown.limitBytes shouldBe 1L
    thrown.observedBytes should be > 1L
    cogroupResult(generous) should have size 3
    // The reservation is released after the failure: a fresh unlimited run succeeds.
    cogroupResult() should have size 3
  }

  it should "drop null keys like today" in {
    ScarletRuntime.get.shuffle.clear()
    val left = toDataset(Seq(nullKey -> 1, Some("a") -> 2))
    val right = toDataset(Seq(nullKey -> 10, Some("a") -> 20))
    val result = TestDatasetSupport.cogroup(left, right).collect().toMap
    result should have size 1
    result(Some("a"))._1 should contain theSameElementsAs Seq(2)
    result(Some("a"))._2 should contain theSameElementsAs Seq(20)
  }

  // The row-path distinct stage only runs with columnar execution off; the typed columnar
  // distinct reserves through `ColumnDistinct` instead.
  private def collectDistinct[A](
      dataset: Dataset[A],
      options: QueryOptions = QueryOptions(),
  ): Iterable[A] = {
    EngineConfig.set(EngineConfig.get.copy(columnarExecution = false))
    try dataset.collect(options)
    finally EngineConfig.set(EngineConfig.get.copy(columnarExecution = true))
  }

  "distinct" should "match today's behavior with no limit" in {
    ScarletRuntime.get.shuffle.clear()
    val result = collectDistinct(toDataset(Seq(3, 1, 4, 1, 5, 9, 2, 6, 5)).distinct())
    result.toSet shouldBe Set(1, 2, 3, 4, 5, 6, 9)
  }

  it should "fail with a one-byte limit and succeed under a generous one" in {
    val dataset = toDataset(Seq(3, 1, 4, 1, 5, 9, 2, 6, 5)).distinct()
    val thrown = intercept[MemoryLimitExceededException] { collectDistinct(dataset, tiny) }
    thrown.limitBytes shouldBe 1L
    collectDistinct(dataset, generous).toSet shouldBe Set(1, 2, 3, 4, 5, 6, 9)
    collectDistinct(dataset).toSet shouldBe Set(1, 2, 3, 4, 5, 6, 9)
  }

  it should "succeed with a one-byte limit on empty input" in {
    collectDistinct(toDataset(Seq.empty[Int]).distinct(), tiny).toSeq shouldBe empty
  }

  "repartition" should "match today's behavior with no limit" in {
    ScarletRuntime.get.shuffle.clear()
    val result = toDataset(Seq(3, 1, 4, 1, 5, 9, 2, 6)).repartition(2).collect().toSeq
    result should contain theSameElementsAs Seq(3, 1, 4, 1, 5, 9, 2, 6)
  }

  it should "fail with a one-byte limit and succeed under a generous one" in {
    val dataset = toDataset(Seq(3, 1, 4, 1, 5, 9, 2, 6)).repartition(2)
    val thrown = intercept[MemoryLimitExceededException] { dataset.collect(tiny) }
    thrown.limitBytes shouldBe 1L
    val generousResult = dataset.collect(generous).toSeq
    generousResult should contain theSameElementsAs Seq(3, 1, 4, 1, 5, 9, 2, 6)
    val unlimitedResult = dataset.collect().toSeq
    unlimitedResult should contain theSameElementsAs Seq(3, 1, 4, 1, 5, 9, 2, 6)
  }

  it should "succeed with a one-byte limit on empty input" in {
    toDataset(Seq.empty[Int]).repartition(2).collect(tiny).toSeq shouldBe empty
  }
}
