package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, Rel, SortKey, WideInput, WideRel}

/**
 * A wide group, sort, or join above a typed row op still runs on the miss path: the child is
 * executed as rows in the same job, encoded once, and finished on [[Executor]] with columnar
 * execution off. Results must match the test oracles.
 */
class TestWideRowChildStages
    extends AnyFlatSpec
    with Matchers
    with WideStageSupport
    with BeforeAndAfterEach
    with ConfLifecycleNoClear:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    EngineConfig.set(
      originalConf.copy(
        columnarExecution = false,
        columnarBatchSize = 8192,
        threadPoolSize = 2,
        defaultPartitions = 4,
        spillEnabled = false,
      ),
    )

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

  private def checkChild(child: Dataset[Row]): Unit =
    val grouped = child.groupColumns(0, 1)
    // sortColumn needs WideFields.known, which does not walk typed row ops.
    val sorted = DatasetPlans(
      WideRel.map(child.plan)(rel => Rel.Sort(rel, SortKey.fromPairs(Vector((0, false))))),
    )
    val hashed = child.hashJoinColumns(more, 0, 0)
    checksum(grouped, WideGroupRows.partitions(grouped.plan))
    checksum(sorted, WideOrderRows.sort(sorted.plan), ordered = true)
    checksum(hashed, WideJoinRows.partitions(hashed.plan))

  private def keepNonZero(row: Row, ordinal: Int): Boolean =
    row.cells.lift(ordinal) match
      case Some(Cell.Int32(value)) => value != 0
      case Some(Cell.Int64(value)) => value != 0L
      case Some(Cell.Null) => false
      case Some(_) => true
      case None => false

  private def joined: Dataset[Row] =
    left.hashJoinColumns(right, 0, 0)

  private def otherJoined: Dataset[Row] =
    DatasetPlans
      .ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2)),
          WideInput.ints("q", Array(3, 5)),
        ),
        2,
      )
      .hashJoinColumns(right, 0, 0)

  private def left: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts("k", Array(1, 1, 0, 2, 2), Array(true, true, false, true, true)),
        WideInput.nullableInts("q", Array(10, 0, 7, 4, 8), Array(true, false, true, true, true)),
      ),
      2,
    )

  private def right: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array(2, 2, 1, 1)),
        WideInput.nullableLongs("p", Array(5L, 0L, 100L, 7L), Array(true, false, true, true)),
      ),
      2,
    )

  private def more: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(WideInput.ints("k", Array(1, 2)), WideInput.ints("r", Array(9, 8))),
      2,
    )
