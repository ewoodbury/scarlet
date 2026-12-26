package com.ewoodbury.scarlet.core

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.api.{Dataset, TestDatasetSupport}
import com.ewoodbury.scarlet.core.internal.{AggKind, JoinPlace, Partition, Plan, Rel}

class TestShuffleOperationsPlan extends AnyFlatSpec with Matchers {
  val toDataset: [T] => (seq: Seq[T]) => Dataset[T] = [T] =>
    (seq: Seq[T]) => DatasetPlans(Plan.Source(Seq(Partition(seq))))

  "Shuffle transformations" should "create groupByKey transformations without triggering computation" in {
    val source = toDataset(Seq(1 -> "one", 2 -> "two", 3 -> "three"))
    val grouped = source.groupByKey

    // Should create the transformation successfully
    grouped.plan match {
      case Plan.RelOp(Rel.Aggregate(_, _, _, Some(AggKind.GroupByKey)), Vector(sourcePlan), _) =>
        sourcePlan shouldBe source.plan
      case _ => fail("Expected a typed group")
    }
  }

  it should "create reduceByKey transformations without triggering computation" in {
    val source = toDataset(Seq("one" -> 1, "one" -> 1, "two" -> 2))
    val reduced = source.reduceByKey((a: Int, b: Int) => a + b)

    // Should create the transformation successfully
    reduced.plan match {
      case Plan.RelOp(
            Rel.Aggregate(_, _, _, Some(AggKind.ReduceByKey(_))),
            Vector(sourcePlan),
            _,
          ) =>
        sourcePlan shouldBe source.plan
      case _ => fail("Expected a typed reduce")
    }
  }

  it should "create sortBy transformations without triggering computation" in {
    val source = toDataset(Seq(3, 1, 4, 1, 5))
    val sorted = source.sortBy(identity)

    // Should create the transformation successfully
    sorted.plan shouldBe a[Plan.SortByOp[?, ?]]

    // Verify the source plan is preserved
    sorted.plan match {
      case Plan.SortByOp(sourcePlan, _, _) => sourcePlan shouldBe source.plan
      case _ => fail("Expected SortByOp")
    }
  }

  it should "create join transformations without triggering computation" in {
    val left = toDataset(Seq(1 -> "one", 2 -> "two"))
    val right = toDataset(Seq(1 -> "uno", 2 -> "dos"))
    val joined = left.join(right)

    joined.plan match {
      case Plan.RelOp(
            Rel.Join(_, _, _, _, _, _, JoinPlace.Inner, None),
            Vector(leftPlan, rightPlan),
            _,
          ) =>
        leftPlan shouldBe left.plan
        rightPlan shouldBe right.plan
      case _ => fail("Expected a typed join")
    }
  }

  it should "create cogroup transformations without triggering computation" in {
    val left = toDataset(Seq(1 -> "one", 2 -> "two"))
    val right = toDataset(Seq(1 -> "uno", 2 -> "dos"))
    val cogrouped = TestDatasetSupport.cogroup(left, right)

    // Should create the transformation successfully
    cogrouped.plan shouldBe a[Plan.CoGroupOp[?, ?, ?]]

    // Verify both source plans are preserved
    cogrouped.plan match {
      case Plan.CoGroupOp(leftPlan, rightPlan) =>
        leftPlan shouldBe left.plan
        rightPlan shouldBe right.plan
      case _ => fail("Expected CoGroupOp")
    }
  }

  it should "create chained narrow-then-shuffle transformation plans correctly" in {
    val source = toDataset(Seq(1 -> "one", 2 -> "two"))
    val mapped = source.map(x => (x._1 + 10, x._2.toUpperCase(java.util.Locale.ENGLISH)))
    val grouped = mapped.groupByKey

    // Should create the transformation chain correctly
    grouped.plan match {
      case Plan.RelOp(Rel.Aggregate(_, _, _, Some(AggKind.GroupByKey)), Vector(innerPlan), _) =>
        innerPlan shouldBe a[Plan.MapOp[?, ?]]
      case _ => fail("Expected a typed group")
    }
  }

  it should "create chained shuffle-then-narrow transformation plans correctly" in {
    val source = toDataset(Seq(1 -> "one", 2 -> "two"))
    val grouped = source.groupByKey
    val mapped = grouped.map(_.toString)

    // Should create the transformation chain correctly
    mapped.plan shouldBe a[Plan.MapOp[?, ?]]

    // Verify the structure
    mapped.plan match {
      case Plan.MapOp(innerPlan, _) =>
        innerPlan match {
          case Plan.RelOp(Rel.Aggregate(_, _, _, Some(AggKind.GroupByKey)), _, _) => succeed
          case _ => fail("Expected a typed group")
        }
      case _ => fail("Expected MapOp")
    }
  }
}
