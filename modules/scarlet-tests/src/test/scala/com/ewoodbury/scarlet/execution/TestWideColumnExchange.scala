package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.columnar.ColumnBatch
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.runtime.local.LocalShuffleService

/**
 * The Option B group and join shuffle writes column batches, not `(key, (index, row))` tuples,
 * through the job-scoped [[com.ewoodbury.scarlet.runtime.api.ShuffleService]].
 */
class TestWideColumnExchange extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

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

  "a column exchange write" should "store column batches and release them with the job" in {
    val before = storedCount
    val id = JobScope.using(42L) {
      WideColumnExchange.write(
        ScarletRuntime.get.shuffle,
        ExecutionService.get.executePartitions(source.plan),
        Vector(0),
        Vector(ColumnField("k", ColumnKind.Int32), ColumnField("q", ColumnKind.Int32)),
        4,
      )
    }
    val shuffle = ScarletRuntime.get.shuffle
    val batches = (0 until 4).flatMap { index =>
      shuffle.readValues[ColumnBatch](id, PartitionId(index))
    }
    batches.isEmpty shouldBe false
    batches.foreach { batch =>
      batch shouldBe a[ColumnBatch]
    }
    storedCount should be > before
    shuffle.releaseJob(42L)
    storedCount shouldBe before
  }

  "a group miss after a column exchange" should "match the oracle checksum" in {
    val planned = source.groupColumns(0, 1)
    checksum(planned, WideGroupRows.partitions(groupOp(planned)))
  }

  "a join miss after a column exchange" should "match the oracle checksum" in {
    val planned = source.hashJoinColumns(right, 0, 0)
    checksum(planned, WideJoinRows.partitions(joinOp(planned)))
  }

  private def checksum(
      planned: DistCollection[WideRow],
      oracleParts: Seq[Partition[WideRow]],
  ): Unit =
    val staged = ExecutionService.get.executePartitions(planned.plan)
    val stagedSum = PlanParity.checksumCells(cellsInOrder(staged), ordered = false)
    val oracleSum = PlanParity.checksumCells(cellsInOrder(oracleParts), ordered = false)
    stagedSum shouldBe oracleSum
    storedCount shouldBe 0

  private def cellsInOrder(parts: Seq[Partition[WideRow]]): Seq[Vector[Cell]] =
    parts.iterator.flatMap(_.data.iterator).map(_.cells).toSeq

  private def groupOp(planned: DistCollection[WideRow]): Plan.WideGroupOp =
    planned.plan match
      case op: Plan.WideGroupOp => op
      case other => fail(s"expected WideGroupOp, found $other")

  private def joinOp(planned: DistCollection[WideRow]): Plan.WideJoinOp =
    planned.plan match
      case op: Plan.WideJoinOp => op
      case other => fail(s"expected WideJoinOp, found $other")

  private def storedCount: Int =
    ScarletRuntime.get.shuffle match
      case local: LocalShuffleService => local.storedCount
      case _ => fail("expected LocalShuffleService")

  private def source: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(
        WideInput.nullableInts("k", Array(1, 1, 0, 2, 2), Array(true, true, false, true, true)),
        WideInput.ints("q", Array(10, 0, 7, 4, 8)),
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
