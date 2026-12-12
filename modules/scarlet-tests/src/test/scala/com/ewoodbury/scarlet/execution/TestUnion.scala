package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.{Plan, Rel, ScarletConf, SetKind, SortKind}
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/** Columnar union: concatenation of two same-kind inputs, duplicates kept. */
class TestUnion extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private val original = ScarletConf.get

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    ScarletConf.set(original.copy(columnarExecution = true, threadPoolSize = 1))

  override def afterEach(): Unit =
    ScarletRuntime.get.shuffle.clear()
    ScarletConf.set(original)
    ()

  "a union" should "concatenate both sides and keep duplicates" in {
    val left = DistCollection(Seq(1, 2), 2)
    val right = DistCollection(Seq(2, 3), 2)
    val union = left.union(right)
    union.plan match
      case Plan.RelOp(
            Rel.Union(Rel.ElemScan(_), Rel.ElemScan(_), Some(SetKind.Element)),
            Vector(leftPlan, rightPlan),
          ) =>
        leftPlan shouldBe left.plan
        rightPlan shouldBe right.plan
      case other => fail(s"expected a typed union, got $other")

    union.collect() shouldBe Seq(1, 2, 2, 3)
    ColumnarPlanner.partitioning(union.plan).map(_.numPartitions) shouldBe Some(4)
  }

  it should "match the row path when both sides are empty" in {
    val left = DistCollection(Seq.empty[Int], 2)
    val right = DistCollection(Seq.empty[Int], 1)
    val union = left.union(right)

    union.collect() shouldBe empty
    /* An empty int source has no witness, so classification refuses it and the union stays on
     * rows. */
    ColumnarPlanner.lower(union.plan) shouldBe Option.empty[PhysicalOp]
  }

  it should "concatenate pair inputs" in {
    val left = DistCollection(Seq(1 -> 10), 1)
    val right = DistCollection(Seq(2 -> 20), 1)
    val union = left.union(right)

    union.collect().toSeq shouldBe Seq(1 -> 10, 2 -> 20)
  }

  it should "keep empty pair sides on the row path without a witness" in {
    val union =
      DistCollection(Seq.empty[(Int, Int)], 2).union(DistCollection(Seq.empty[(Int, Int)], 1))
    union.collect() shouldBe empty
    // An empty pair source has no witness either, so the union stays on the row path.
    ColumnarPlanner.lower(union.plan) shouldBe Option.empty[PhysicalOp]
  }

  it should "publish an element intersect and except as rels" in {
    val left = DistCollection(Seq(1, 2, 2), 2)
    val right = DistCollection(Seq(2, 3), 2)
    val shared = left.intersect(right)
    shared.plan match
      case Plan.RelOp(
            Rel.Intersect(
              Rel.ElemScan(_),
              Rel.ElemScan(_),
              false,
              Some(SetKind.Element),
            ),
            Vector(leftPlan, rightPlan),
          ) =>
        leftPlan shouldBe left.plan
        rightPlan shouldBe right.plan
      case other => fail(s"expected a typed intersect, got $other")
    val dropped = left.except(right)
    dropped.plan match
      case Plan.RelOp(
            Rel.Except(Rel.ElemScan(_), Rel.ElemScan(_), false, Some(SetKind.Element)),
            _,
          ) =>
        ()
      case other => fail(s"expected a typed except, got $other")
    shared.collect().toSeq.sorted shouldBe Seq(2)
    dropped.collect().toSeq.sorted shouldBe Seq(1)
  }

  it should "dedupe an element union" in {
    val left = DistCollection(Seq(1, 2, 2), 2)
    val right = DistCollection(Seq(2, 3), 2)
    val distinct = left.union(right).distinct()
    distinct.plan match
      case Plan.RelOp(Rel.Distinct(Rel.ElemScan(_), Some(_)), Vector(source)) =>
        source shouldBe left.union(right).plan
      case other => fail(s"expected an element distinct, got $other")
    distinct.collect().toSeq.sorted shouldBe Seq(1, 2, 3)
  }

  it should "union, intersect, and except element distincts" in {
    val left = DistCollection(Seq(1, 1, 2), 2).distinct()
    val right = DistCollection(Seq(2, 2, 3), 2).distinct()
    val union = left.union(right)
    union.plan match
      case Plan.RelOp(
            Rel.Union(Rel.ElemScan(_), Rel.ElemScan(_), Some(SetKind.Element)),
            Vector(leftPlan, rightPlan),
          ) =>
        leftPlan shouldBe left.plan
        rightPlan shouldBe right.plan
      case other => fail(s"expected a typed union of distincts, got $other")
    union.collect().toSeq.sorted shouldBe Seq(1, 2, 2, 3)
    left.intersect(right).collect().toSeq.sorted shouldBe Seq(2)
    left.except(right).collect().toSeq.sorted shouldBe Seq(1)
  }

  it should "union two typed int sorts" in {
    val left = DistCollection.ofIntPairs(Array(2, 1), Array(20, 10), 2)
    val right = DistCollection.ofIntPairs(Array(0), Array(1), 1)
    val union = left.sortByIntKey.union(right.sortByIntKey)
    union.plan match
      case Plan.RelOp(
            Rel.Union(Rel.ElemScan(_), Rel.ElemScan(_), Some(SetKind.Element)),
            Vector(
              Plan.RelOp(Rel.Sort(_, _, Some(SortKind.IntKey)), _),
              Plan.RelOp(Rel.Sort(_, _, Some(SortKind.IntKey)), _),
            ),
          ) =>
        ()
      case other => fail(s"expected a union of typed sorts, got $other")
    union.collect().toVector.sortBy(_._1) shouldBe left
      .sortBy(_._1)
      .union(right.sortBy(_._1))
      .collect()
      .toVector
      .sortBy(_._1)
  }
