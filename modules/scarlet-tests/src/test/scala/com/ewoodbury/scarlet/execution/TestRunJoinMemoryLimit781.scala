package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, JoinPlace, Plan, TypedJoin}
import com.ewoodbury.scarlet.core.{MemoryLimitExceededException, QueryOptions}
import com.ewoodbury.scarlet.execution.SuiteFixtures.*
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/**
 * Assignment 781: long and string outer joins and sort-merge inner joins reserve their retained
 * build side, or the sorted copies of both sides for sort-merge, against the active query's memory
 * account. With spilling off, a `memoryLimitBytes` of 1 byte fails with
 * [[MemoryLimitExceededException]] instead of growing without bound; with no limit or a generous
 * one, results match the row path. The reservation is released after success and after failure.
 */
class TestRunJoinMemoryLimit781
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach
    with ConfLifecycle:

  private val partitions = 4
  private val tiny = QueryOptions(memoryLimitBytes = Some(1L))
  private val generous = QueryOptions(memoryLimitBytes = Some(1L << 40))

  override def beforeEach(): Unit =
    super.beforeEach()
    EngineConfig.set(originalConf.copy(columnarExecution = true, spillEnabled = false))
    ScarletRuntime.get.shuffle.clear()

  private def collect[A](plan: Plan[A], options: QueryOptions = QueryOptions()): Seq[A] =
    ScarletRuntime.get.shuffle.clear()
    DatasetPlans(plan).collect(options).toSeq

  private def check[A](plan: Plan[A], expected: Seq[A]): Unit =
    collect(plan) should contain theSameElementsAs expected
    collect(plan, generous) should contain theSameElementsAs expected
    val thrown = intercept[MemoryLimitExceededException] { collect(plan, tiny) }
    thrown.limitBytes shouldBe 1L
    thrown.observedBytes should be > 1L
    // The failed reservation releases, so a later collect still works.
    collect(plan, generous) should contain theSameElementsAs expected

  @SuppressWarnings(Array("org.wartremover.warts.Any"))
  private def checkAny(plan: Plan[?], expected: Seq[?]): Unit =
    collectAny(plan) should contain theSameElementsAs expected
    collectAny(plan, generous) should contain theSameElementsAs expected
    val thrown = intercept[MemoryLimitExceededException] { collectAny(plan, tiny) }
    thrown.limitBytes shouldBe 1L
    thrown.observedBytes should be > 1L
    // The failed reservation releases, so a later collect still works.
    collectAny(plan, generous) should contain theSameElementsAs expected

  private def collectAny(plan: Plan[?], options: QueryOptions = QueryOptions()): Seq[?] =
    ScarletRuntime.get.shuffle.clear()
    DatasetPlans(plan).collect(options).toSeq

  private def innerSortMerge[K, V, W](
      left: Dataset[(K, V)],
      right: Dataset[(K, W)],
  ): Plan[(K, (V, W))] =
    TypedJoin.plan(
      left.plan,
      right.plan,
      JoinPlace.Inner,
      TypedJoin.hint(Some(Plan.JoinStrategy.SortMerge)),
    )

  private def outer[K, V, W](
      side: String,
      left: Dataset[(K, V)],
      right: Dataset[(K, W)],
      strategy: Plan.JoinStrategy,
  ): Plan[?] =
    val hint = TypedJoin.hint(Some(strategy))
    side match
      case "left" => TypedJoin.leftOuter(left.plan, right.plan, hint)
      case "right" => TypedJoin.rightOuter(left.plan, right.plan, hint)
      case "full" => TypedJoin.fullOuter(left.plan, right.plan, hint)
      case other => fail(s"unknown side $other")

  private val intLeft = DatasetPlans.ofIntPairs(Array(1, 2, 3), Array(10, 20, 30), partitions)
  private val intRight = DatasetPlans.ofIntPairs(Array(2, 3, 4), Array(200, 300, 400), partitions)
  private val longLeft =
    DatasetPlans.ofLongPairs(Array(1L, 2L, 3L), Array(10L, 20L, 30L), partitions)
  private val longRight =
    DatasetPlans.ofLongPairs(Array(2L, 3L, 4L), Array(200L, 300L, 400L), partitions)
  private val stringLeft = DatasetPlans.fromIterable(Seq("a" -> 1, "b" -> 2, "c" -> 3), partitions)
  private val stringRight =
    DatasetPlans.fromIterable(Seq("b" -> 20, "c" -> 30, "d" -> 40), partitions)

  private val innerExpected = Seq((2, (20, 200)), (3, (30, 300)))
  private val longInnerExpected = Seq((2L, (20L, 200L)), (3L, (30L, 300L)))
  private val stringInnerExpected = Seq(("b", (2, 20)), ("c", (3, 30)))

  "an int sort-merge inner join" should "match the oracle and fail at 1 byte" in {
    check(innerSortMerge(intLeft, intRight), innerExpected)
  }

  "a long sort-merge inner join" should "match the oracle and fail at 1 byte" in {
    check(innerSortMerge(longLeft, longRight), longInnerExpected)
  }

  "a string sort-merge inner join" should "match the oracle and fail at 1 byte" in {
    check(innerSortMerge(stringLeft, stringRight), stringInnerExpected)
  }

  "long outer joins" should "match the oracle and fail at 1 byte for each strategy" in {
    val expected = Map(
      "left" -> Seq(
        (1L, (10L, None)),
        (2L, (20L, Some(200L))),
        (3L, (30L, Some(300L))),
      ),
      "right" -> Seq(
        (2L, (Some(20L), 200L)),
        (3L, (Some(30L), 300L)),
        (4L, (None, 400L)),
      ),
      "full" -> Seq(
        (1L, (Some(10L), None)),
        (2L, (Some(20L), Some(200L))),
        (3L, (Some(30L), Some(300L))),
        (4L, (None, Some(400L))),
      ),
    )
    Seq(
      Plan.JoinStrategy.ShuffleHash,
      Plan.JoinStrategy.Broadcast,
      Plan.JoinStrategy.SortMerge,
    ).foreach { strategy =>
      Seq("left", "right", "full").foreach { side =>
        checkAny(outer(side, longLeft, longRight, strategy), expected(side))
      }
    }
  }

  "string outer joins" should "match the oracle and fail at 1 byte for each strategy" in {
    val expected = Map(
      "left" -> Seq(
        ("a", (1, None)),
        ("b", (2, Some(20))),
        ("c", (3, Some(30))),
      ),
      "right" -> Seq(
        ("b", (Some(2), 20)),
        ("c", (Some(3), 30)),
        ("d", (None, 40)),
      ),
      "full" -> Seq(
        ("a", (Some(1), None)),
        ("b", (Some(2), Some(20))),
        ("c", (Some(3), Some(30))),
        ("d", (None, Some(40))),
      ),
    )
    Seq(
      Plan.JoinStrategy.ShuffleHash,
      Plan.JoinStrategy.Broadcast,
      Plan.JoinStrategy.SortMerge,
    ).foreach { strategy =>
      Seq("left", "right", "full").foreach { side =>
        checkAny(outer(side, stringLeft, stringRight, strategy), expected(side))
      }
    }
  }

  @SuppressWarnings(Array("org.wartremover.warts.Any"))
  private def assertNullKeys(left: Dataset[(Long, Long)], right: Dataset[(Long, Long)]): Unit =
    Seq("left", "right", "full").foreach { side =>
      Seq(Plan.JoinStrategy.ShuffleHash, Plan.JoinStrategy.Broadcast, Plan.JoinStrategy.SortMerge)
        .foreach { strategy =>
          val plan = outer(side, left, right, strategy)
          val columnar = collectAny(plan, generous)
          EngineConfig.set(originalConf.copy(columnarExecution = false, spillEnabled = false))
          val row = collectAny(plan, generous)
          EngineConfig.set(originalConf.copy(columnarExecution = true, spillEnabled = false))
          columnar should contain theSameElementsAs row
          // The null-key rows never match: a left null is kept only by left/full, a right
          // null only by right/full, so left and right keep 3 rows and full keeps 5.
          columnar.size shouldBe (if (side == "full") then 5 else 3)
          intercept[MemoryLimitExceededException] { collectAny(plan, tiny) }
        }
    }

  "outer joins with null keys" should "keep today's behavior on the columnar and row paths" in {
    val left = DatasetPlans.fromIterable(
      Seq(
        longPair(boxedLong(1L), boxedLong(10L)),
        longPair(noLong, boxedLong(99L)),
        longPair(boxedLong(2L), boxedLong(20L)),
      ),
      partitions,
    )
    val right = DatasetPlans.fromIterable(
      Seq(
        longPair(boxedLong(2L), boxedLong(200L)),
        longPair(noLong, boxedLong(98L)),
        longPair(boxedLong(3L), boxedLong(300L)),
      ),
      partitions,
    )
    assertNullKeys(left, right)
  }
