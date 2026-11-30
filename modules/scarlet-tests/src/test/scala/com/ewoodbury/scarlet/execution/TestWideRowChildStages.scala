package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*

/**
 * A wide group, sort, or join above a typed row op is not stageable. The miss path must still
 * run the child as rows in the same job and match the test oracles with columnar execution off.
 */
class TestWideRowChildStages extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private val originalConf = ScarletConf.get

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    ScarletConf.set(
      originalConf.copy(
        columnarExecution = false,
        columnarBatchSize = 8192,
        threadPoolSize = 2,
        defaultShufflePartitions = 4,
        spillEnabled = false,
      ),
    )

  override def afterEach(): Unit =
    ScarletConf.set(originalConf)
    ()

  "WideAfterMiss" should "name the first unstageable child" in {
    val planned = DistCollection(Plan.WideSortOp(joined.union(otherJoined).plan, Vector((0, false))))
    WideAfterMiss.unstageableLabel(planned.plan) shouldBe "UnionOp under WideSortOp"
  }

  "a filter child" should "run under group, sort, and join when columnar is off" in {
    checkChild(joined.filter(row => keepNonZero(row, 1)))
  }

  "a map child" should "run under group, sort, and join when columnar is off" in {
    checkChild(joined.map(row => row))
  }

  "a union child" should "run under group, sort, and join when columnar is off" in {
    checkChild(joined.union(otherJoined))
  }

  "a distinct child" should "run under group, sort, and join when columnar is off" in {
    checkChild(joined.distinct())
  }

  "a repartition child" should "run under group, sort, and join when columnar is off" in {
    checkChild(joined.repartition(4))
  }

  "a coalesce child" should "run under group, sort, and join when columnar is off" in {
    checkChild(joined.coalesce(1))
  }

  private def checkChild(child: DistCollection[WideRow]): Unit =
    val grouped = child.groupColumns(0, 1)
    // sortColumn needs WideFields.known, which does not walk typed row ops.
    val sorted = DistCollection(Plan.WideSortOp(child.plan, Vector((0, false))))
    val hashed = child.hashJoinColumns(more, 0, 0)
    StageBuilderWide.stageable(grouped.plan) shouldBe false
    StageBuilderWide.stageable(sorted.plan) shouldBe false
    StageBuilderWide.stageable(hashed.plan) shouldBe false
    checksum(grouped, WideGroupRows.partitions(groupOp(grouped)))
    checksum(sorted, WideOrderRows.sort(sortOp(sorted)), ordered = true)
    checksum(hashed, WideJoinRows.partitions(joinOp(hashed)))

  private def checksum(
      planned: DistCollection[WideRow],
      oracleParts: Seq[Partition[WideRow]],
      ordered: Boolean = false,
  ): Unit =
    val staged = ExecutionService.get.executePartitions(planned.plan)
    val stagedSum = PlanParity.checksumCells(cellsInOrder(staged), ordered)
    val oracleSum = PlanParity.checksumCells(cellsInOrder(oracleParts), ordered)
    stagedSum shouldBe oracleSum

  private def cellsInOrder(parts: Seq[Partition[WideRow]]): Seq[Vector[Cell]] =
    parts.iterator.flatMap(_.data.iterator).map(_.cells).toSeq

  private def keepNonZero(row: WideRow, ordinal: Int): Boolean =
    row.cells.lift(ordinal) match
      case Some(Cell.Int32(value)) => value != 0
      case Some(Cell.Int64(value)) => value != 0L
      case Some(Cell.Null) => false
      case Some(_) => true
      case None => false

  private def groupOp(planned: DistCollection[WideRow]): Plan.WideGroupOp =
    planned.plan match
      case op: Plan.WideGroupOp => op
      case other => fail(s"expected WideGroupOp, found $other")

  private def sortOp(planned: DistCollection[WideRow]): Plan.WideSortOp =
    planned.plan match
      case op: Plan.WideSortOp => op
      case other => fail(s"expected WideSortOp, found $other")

  private def joinOp(planned: DistCollection[WideRow]): Plan.WideJoinOp =
    planned.plan match
      case op: Plan.WideJoinOp => op
      case other => fail(s"expected WideJoinOp, found $other")

  private def joined: DistCollection[WideRow] =
    left.hashJoinColumns(right, 0, 0)

  private def otherJoined: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(
        WideInput.ints("k", Array(1, 2)),
        WideInput.ints("q", Array(3, 5)),
      ),
      2,
    ).hashJoinColumns(right, 0, 0)

  private def left: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(
        WideInput.nullableInts("k", Array(1, 1, 0, 2, 2), Array(true, true, false, true, true)),
        WideInput.nullableInts("q", Array(10, 0, 7, 4, 8), Array(true, false, true, true, true)),
      ),
      2,
    )

  private def right: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(
        WideInput.ints("k", Array(2, 2, 1, 1)),
        WideInput.nullableLongs("p", Array(5L, 0L, 100L, 7L), Array(true, false, true, true)),
      ),
      2,
    )

  private def more: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(WideInput.ints("k", Array(1, 2)), WideInput.ints("r", Array(9, 8))),
      2,
    )
