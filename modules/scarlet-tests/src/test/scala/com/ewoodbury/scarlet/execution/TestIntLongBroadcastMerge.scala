package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.internal.{Plan, TypedJoin}

/**
 * Broadcast and sort-merge joins of `mapValues` from `(Int, Int)` to `(Int, Long)`.
 *
 * A null key does not match. The preserved side keeps it, and the other value is absent. A null
 * long stays null and is not a missing partner. The row path ignores the strategy hint, so a
 * present-value collect is the oracle. An int-pair join stays the int class.
 */
class TestIntLongBroadcastMerge extends IntLongJoinSupport:

  "broadcast and sort-merge" should "match the row join for present longs" in {
    val left = widened(Array(1, 2, 2), Array(10, 20, 30))
    val right = widened(Array(2, 4), Array(5, 6))
    val filtered = left.filterValues((value: Long) => value > 15L)

    checkPresent(Plan.JoinStrategy.Broadcast, left, right, filtered, broadcastShapes)
    checkPresent(Plan.JoinStrategy.SortMerge, left, right, filtered, sortMergeShapes)
  }

  it should "keep a null key on the preserved side" in {
    val left = pairs(
      Seq(cell(intRef(1), intRef(10)), cell(absentInt, intRef(4))),
    ).mapValues((value: Int) => value.toLong)
    val right = pairs(
      Seq(cell(intRef(1), intRef(5)), cell(absentInt, intRef(9))),
    ).mapValues((value: Int) => value.toLong)

    List(Plan.JoinStrategy.Broadcast, Plan.JoinStrategy.SortMerge).foreach { strategy =>
      same(inner(left, right, strategy))
      same(leftOuter(left, right, strategy))
      same(rightOuter(left, right, strategy))
      same(fullOuter(left, right, strategy))
    }
  }

  it should "keep a null long and still tell a missing partner apart" in {
    val left = pairs(
      Seq(cell(intRef(2), intRef(8)), cell(intRef(1), absentInt)),
    ).mapValues((value: Int) => value.toLong)
    val right = pairs(
      Seq(cell(intRef(1), intRef(5)), cell(intRef(3), intRef(7))),
    ).mapValues((value: Int) => value.toLong)
    val matched = Seq((Some(1), LongCell.NullLong, LongCell.Value(5L)))
    val leftOnly = (Some(2), LongCell.Value(8L), LongCell.Missing)
    val rightOnly = (Some(3), LongCell.Missing, LongCell.Value(7L))

    // Row mapValues unboxes a null int to zero, so that collect is not the oracle.
    List(Plan.JoinStrategy.Broadcast, Plan.JoinStrategy.SortMerge).foreach { strategy =>
      seen(columnar(inner(left, right, strategy))) shouldBe matched
      seen(columnar(leftOuter(left, right, strategy))) shouldBe matched :+ leftOnly
      seen(columnar(rightOuter(left, right, strategy))) shouldBe matched :+ rightOnly
      seen(columnar(fullOuter(left, right, strategy))) shouldBe matched ++ Seq(leftOnly, rightOnly)
    }
  }

  private val broadcastShapes = Shapes(
    "IntLongBroadcastJoin(IntLongMapValue(Scan), IntLongMapValue(Scan))",
    "IntLongBroadcastLeftOuter(IntLongMapValue(Scan), IntLongMapValue(Scan))",
    "IntLongBroadcastRightOuter(IntLongMapValue(Scan), IntLongMapValue(Scan))",
    "IntLongBroadcastFullOuter(IntLongMapValue(Scan), IntLongMapValue(Scan))",
    "IntLongBroadcastLeftOuter(FilterValue(IntLongMapValue(Scan)), IntLongMapValue(Scan))",
  )

  private val sortMergeShapes = Shapes(
    "IntLongSortMergeJoin(Exchange(IntLongMapValue(Scan)), Exchange(IntLongMapValue(Scan)))",
    "IntLongSortMergeLeftOuter(Exchange(IntLongMapValue(Scan)), Exchange(IntLongMapValue(Scan)))",
    "IntLongSortMergeRightOuter(Exchange(IntLongMapValue(Scan)), Exchange(IntLongMapValue(Scan)))",
    "IntLongSortMergeFullOuter(Exchange(IntLongMapValue(Scan)), Exchange(IntLongMapValue(Scan)))",
    "IntLongSortMergeLeftOuter(Exchange(FilterValue(IntLongMapValue(Scan))), " +
      "Exchange(IntLongMapValue(Scan)))",
  )

  private def checkPresent(
      strategy: Plan.JoinStrategy,
      left: Dataset[(Int, Long)],
      right: Dataset[(Int, Long)],
      filtered: Dataset[(Int, Long)],
      shapes: Shapes,
  ): Unit =
    val joined = inner(left, right, strategy)
    val leftJoin = leftOuter(left, right, strategy)
    val rightJoin = rightOuter(left, right, strategy)
    val fullJoin = fullOuter(left, right, strategy)
    val filteredJoin = leftOuter(filtered, right, strategy)

    shape(joined) shouldBe shapes.inner
    shape(leftJoin) shouldBe shapes.left
    shape(rightJoin) shouldBe shapes.right
    shape(fullJoin) shouldBe shapes.full
    shape(filteredJoin) shouldBe shapes.filtered
    same(joined)
    same(leftJoin)
    same(rightJoin)
    same(fullJoin)
    same(filteredJoin)

  private def inner(
      left: Dataset[(Int, Long)],
      right: Dataset[(Int, Long)],
      strategy: Plan.JoinStrategy,
  ): Plan[?] = strategy match
    case Plan.JoinStrategy.Broadcast => left.broadcastJoin(right).plan
    case Plan.JoinStrategy.SortMerge => left.sortMergeJoin(right).plan
    case Plan.JoinStrategy.ShuffleHash => left.shuffleHashJoin(right).plan

  private def leftOuter(
      left: Dataset[(Int, Long)],
      right: Dataset[(Int, Long)],
      strategy: Plan.JoinStrategy,
  ): Plan[?] =
    TypedJoin.leftOuter(left.plan, right.plan, TypedJoin.hint(Some(strategy)))

  private def rightOuter(
      left: Dataset[(Int, Long)],
      right: Dataset[(Int, Long)],
      strategy: Plan.JoinStrategy,
  ): Plan[?] =
    TypedJoin.rightOuter(left.plan, right.plan, TypedJoin.hint(Some(strategy)))

  private def fullOuter(
      left: Dataset[(Int, Long)],
      right: Dataset[(Int, Long)],
      strategy: Plan.JoinStrategy,
  ): Plan[?] =
    TypedJoin.fullOuter(left.plan, right.plan, TypedJoin.hint(Some(strategy)))

  private def same(plan: Plan[?]): Unit =
    // These plans do not share one result type. Collect only needs the plan tree.
    val columnarRows = seen(columnar(plan))
    val rowRows = seen(row(DatasetPlans(plan.asInstanceOf[Plan[Any]]).collect().toList))
    columnarRows shouldBe rowRows

  private final case class Shapes(
      inner: String,
      left: String,
      right: String,
      full: String,
      filtered: String,
  )
