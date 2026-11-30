package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.columnar.{ColumnMetrics, CountingSink}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.runtime.local.{LocalBroadcastService, LocalShuffleService}

/**
 * Option B hash-shuffle stages for wide join and left outer join. Right, full, semi, and anti
 * are not planned. The miss path must match the [[WideJoinRows]] oracle. Hits still go through
 * [[WideRun]].
 */
class TestWideJoinStages extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private val originalConf = ScarletConf.get

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    ScarletConf.set(
      originalConf.copy(
        columnarExecution = true,
        columnarBatchSize = 8192,
        threadPoolSize = 2,
        defaultShufflePartitions = 4,
        spillEnabled = false,
      ),
    )

  override def afterEach(): Unit =
    ScarletConf.set(originalConf)
    ()

  "StageBuilder" should "accept a wide hash join as a hash-shuffle stage" in {
    val planned = left.hashJoinColumns(right, 0, 0)
    val graph = StageBuilder.buildStageGraph(planned.plan)
    val info = graph.stages(graph.finalStageId)
    info.isShuffleStage shouldBe true
    info.wideOp match
      case Some(WideColumnJoinOp(leftKey, rightKey, _, _, outer, broadcast, meta)) =>
        leftKey shouldBe 0
        rightKey shouldBe 0
        outer shouldBe false
        broadcast shouldBe false
        meta.kind shouldBe WideOpKind.Join
        meta.numPartitions shouldBe 4
        meta.joinStrategy shouldBe Some(Plan.JoinStrategy.ShuffleHash)
      case other =>
        fail(s"expected WideColumnJoinOp, found $other")
  }

  it should "honor a broadcast hint on a wide join" in {
    val planned = left.broadcastJoinColumns(right, 0, 0)
    val graph = StageBuilder.buildStageGraph(planned.plan)
    val info = graph.stages(graph.finalStageId)
    info.isShuffleStage shouldBe false
    info.inputSources.foreach {
      case StageBuilder.StageOutput(_) => succeed
      case other => fail(s"expected StageOutput, found $other")
    }
    graph.stages.values.foreach { stage =>
      stage.inputSources.foreach {
        case _: StageBuilder.ShuffleInput => fail("broadcast join must not shuffle")
        case _ => succeed
      }
    }
    info.wideOp match
      case Some(op: WideColumnJoinOp) =>
        op.broadcast shouldBe true
        op.meta.joinStrategy shouldBe Some(Plan.JoinStrategy.Broadcast)
      case other =>
        fail(s"expected WideColumnJoinOp, found $other")
  }

  it should "accept a wide left join" in {
    val planned = left.hashLeftJoinColumns(right, 0, 0)
    val graph = StageBuilder.buildStageGraph(planned.plan)
    val info = graph.stages(graph.finalStageId)
    info.wideOp match
      case Some(op: WideColumnJoinOp) =>
        op.outer shouldBe true
        op.broadcast shouldBe false
        op.meta.kind shouldBe WideOpKind.LeftOuterJoin
      case other =>
        fail(s"expected WideColumnJoinOp, found $other")
  }

  "a wide join miss" should "gather to one partition and match the oracle" in {
    val planned = left.hashJoinColumns(right, 0, 0)
    bothPaths(planned, innerOracle(planned))
  }

  "a wide broadcast join miss" should "match the oracle on both paths" in {
    val planned = left.broadcastJoinColumns(right, 0, 0)
    bothPaths(planned, innerOracle(planned))
  }

  "a long-key wide join miss" should "match the oracle on both paths" in {
    val planned = longLeft.joinColumns(longRight, 0, 0)
    bothPaths(planned, innerOracle(planned))
  }

  "a wide left join miss" should "match the oracle on both paths" in {
    val planned = left.hashLeftJoinColumns(right, 0, 0)
    bothPaths(planned, leftOracle(planned))
  }

  "a wide broadcast left join miss" should "match the oracle on both paths" in {
    val planned = left.broadcastLeftJoinColumns(right, 0, 0)
    bothPaths(planned, leftOracle(planned))
  }

  "a null join key" should "be dropped and match the oracle on both paths" in {
    bothPaths(left.hashJoinColumns(right, 0, 0), innerOracle(left.hashJoinColumns(right, 0, 0)))
  }

  "a duplicate join key" should "emit the cross product and match the oracle" in {
    bothPaths(left.hashJoinColumns(right, 0, 0), innerOracle(left.hashJoinColumns(right, 0, 0)))
  }

  "a shared non-key name" should "keep both columns and match the oracle" in {
    val planned = sharedLeft.hashJoinColumns(sharedRight, 0, 0)
    bothPaths(planned, innerOracle(planned))
    ScarletConf.set(ScarletConf.get.copy(columnarExecution = false))
    val parts = ExecutionService.get.executePartitions(planned.plan)
    parts.headOption.map(_.data).exists(_.isInstanceOf[WideColumns]) shouldBe false
    fieldNames(parts) shouldBe Vector("k", "v", "v")
  }

  "a left (id, v, v_2) joined to (id, v)" should "keep the original names and match the oracle" in {
    val planned = collidingLeft.hashJoinColumns(collidingRight, 0, 0)
    bothPaths(planned, innerOracle(planned))
    ScarletConf.set(ScarletConf.get.copy(columnarExecution = false))
    val parts = ExecutionService.get.executePartitions(planned.plan)
    parts.headOption.map(_.data).exists(_.isInstanceOf[WideColumns]) shouldBe false
    fieldNames(parts) shouldBe Vector("id", "v", "v_2", "v")
  }

  "a join of a colliding-name join" should "keep the original names and match the oracle" in {
    val planned =
      collidingLeft.hashJoinColumns(collidingRight, 0, 0).hashJoinColumns(collidingRight, 0, 0)
    bothPaths(planned, innerOracle(planned))
    ScarletConf.set(ScarletConf.get.copy(columnarExecution = false))
    fieldNames(ExecutionService.get.executePartitions(planned.plan)) shouldBe Vector(
      "id",
      "v",
      "v_2",
      "v",
      "v",
    )
  }

  "duplicate right matches" should "follow the kernel order of the hit path" in {
    val planned = orderedLeft.hashJoinColumns(orderedRight, 0, 0)
    ScarletConf.set(ScarletConf.get.copy(columnarExecution = true))
    val hit = cellsInOrder(ExecutionService.get.executePartitions(planned.plan))
    ScarletConf.set(ScarletConf.get.copy(columnarExecution = false))
    val miss = cellsInOrder(ExecutionService.get.executePartitions(planned.plan))
    miss shouldBe hit
  }

  "an empty left" should "return one empty partition on the stage path" in {
    emptySide(emptyLeft.hashJoinColumns(right, 0, 0))
    emptySide(emptyLeft.hashLeftJoinColumns(right, 0, 0))
  }

  "an empty right" should "return no inner rows and keep left outer rows" in {
    emptySide(left.hashJoinColumns(emptyRight, 0, 0))
    val planned = left.hashLeftJoinColumns(emptyRight, 0, 0)
    bothPaths(planned, leftOracle(planned))
  }

  "a miss across shuffle partitions" should "match the oracle in left first-seen order" in {
    val planned = spreadLeft.hashJoinColumns(spreadRight, 0, 0)
    val used = spreadKeys.map(key => Math.floorMod(key, 4)).toSet
    used.size should be > 1
    val oracle = cellsInOrder(innerOracle(planned))
    oracle.map(_.headOption) shouldBe List(
      Some(Cell.Int32(0)),
      Some(Cell.Int32(1)),
      Some(Cell.Int32(2)),
      Some(Cell.Int32(3)),
    )
    missInOrder(planned, innerOracle(planned)) shouldBe oracle
  }

  "a string-key join" should "be refused without crashing the kernel" in {
    val planned = strings.joinColumns(strings, 0, 0)
    ColumnarPlanner.lower(planned.plan).isDefined shouldBe false
    val thrown = the[IllegalArgumentException] thrownBy {
      ExecutionService.get.executePartitions(planned.plan)
    }
    thrown.getMessage should include("join keys are")
    val oracle = the[IllegalArgumentException] thrownBy {
      WideJoinRows.partitions(joinOp(planned))
    }
    oracle.getMessage shouldBe thrown.getMessage
  }

  "a mismatched-kind join" should "be refused without crashing the kernel" in {
    val planned = left.joinColumns(longRight, 0, 0)
    ColumnarPlanner.lower(planned.plan).isDefined shouldBe false
    val thrown = the[IllegalArgumentException] thrownBy {
      ExecutionService.get.executePartitions(planned.plan)
    }
    thrown.getMessage should include("join keys are")
    val oracle = the[IllegalArgumentException] thrownBy {
      WideJoinRows.partitions(joinOp(planned))
    }
    oracle.getMessage shouldBe thrown.getMessage
  }

  "a join of a lowerable filter" should "keep the children columnar" in {
    val filtered = left.filterColumn(1, ColumnCompare(CompareOp.Ne, ColumnLiteral.Int32(0)))
    val planned = filtered.hashJoinColumns(right, 0, 0)
    ColumnarPlanner.lower(filtered.plan).isDefined shouldBe true
    val oracle = cellsOf(innerOracle(planned))
    val sink = new CountingSink
    val parts = ColumnMetrics.withSink(sink) {
      ExecutionService.get.executePartitions(planned.plan)
    }
    cellsOf(parts) shouldBe oracle
    parts.size shouldBe 1
    sink.batchCount should be > 0L
  }

  "a wide join miss" should "release shuffle data at the end of the job" in {
    onStages(left.hashJoinColumns(right, 0, 0))
    storedCount shouldBe 0
  }

  it should "release shuffle data after a broadcast join miss" in {
    onStages(left.broadcastJoinColumns(right, 0, 0))
    storedCount shouldBe 0
  }

  "a broadcast join miss" should "perform zero shuffle writes and one broadcast" in {
    val beforeShuffle = shuffleWrites
    val beforeBroadcast = broadcastWrites
    onStages(left.broadcastJoinColumns(right, 0, 0))
    storedCount shouldBe 0
    (shuffleWrites - beforeShuffle) shouldBe 0
    (broadcastWrites - beforeBroadcast) shouldBe 1
  }

  private def joinOp(planned: DistCollection[WideRow]): Plan.WideJoinOp =
    planned.plan match
      case op: Plan.WideJoinOp => op
      case other =>
        fail(s"expected WideJoinOp, found ${other.getClass.getName}")

  private def leftOp(planned: DistCollection[WideRow]): Plan.WideLeftJoinOp =
    planned.plan match
      case op: Plan.WideLeftJoinOp => op
      case other =>
        fail(s"expected WideLeftJoinOp, found ${other.getClass.getName}")

  private def innerOracle(planned: DistCollection[WideRow]): Seq[Partition[WideRow]] =
    WideJoinRows.partitions(joinOp(planned))

  private def leftOracle(planned: DistCollection[WideRow]): Seq[Partition[WideRow]] =
    WideJoinRows.leftPartitions(leftOp(planned))

  private def bothPaths(
      planned: DistCollection[WideRow],
      oracleParts: Seq[Partition[WideRow]],
  ): Unit =
    val oracle = cellsOf(oracleParts)
    ScarletConf.set(ScarletConf.get.copy(columnarExecution = true))
    cellsOf(ExecutionService.get.executePartitions(planned.plan)) shouldBe oracle
    val staged = onStages(planned)
    staged.cells shouldBe oracle
    staged.partitions shouldBe 1

  /** Hit-path join order is not a contract; the miss path must follow left first-seen order. */
  private def missInOrder(
      planned: DistCollection[WideRow],
      oracleParts: Seq[Partition[WideRow]],
  ): List[Vector[Cell]] =
    val oracle = cellsInOrder(oracleParts)
    ScarletConf.set(ScarletConf.get.copy(columnarExecution = true))
    cellsOf(ExecutionService.get.executePartitions(planned.plan)) shouldBe cellsOf(oracleParts)
    ScarletConf.set(ScarletConf.get.copy(columnarExecution = false))
    val staged = ExecutionService.get.executePartitions(planned.plan)
    cellsInOrder(staged) shouldBe oracle
    staged.size shouldBe 1
    oracle

  private def emptySide(planned: DistCollection[WideRow]): Unit =
    ScarletConf.set(ScarletConf.get.copy(columnarExecution = false))
    val parts = ExecutionService.get.executePartitions(planned.plan)
    parts.size shouldBe 1
    cellsOf(parts) shouldBe List.empty[Vector[Cell]]

  private final case class Staged(cells: List[Vector[Cell]], partitions: Int)

  private def onStages(planned: DistCollection[WideRow]): Staged =
    ScarletConf.set(ScarletConf.get.copy(columnarExecution = false))
    val parts = ExecutionService.get.executePartitions(planned.plan)
    Staged(cellsOf(parts), parts.size)

  private def fieldNames(parts: Seq[Partition[WideRow]]): Vector[String] =
    parts.headOption.flatMap { part =>
      part.data match
        case columns: WideColumns => Some(columns.fields.map(_.name))
        case rows =>
          rows.iterator.collectFirst { case row: WideRow =>
            row.fields.map(_.name)
          }
    }.getOrElse(Vector.empty[String])

  private def cellsOf(parts: Seq[Partition[WideRow]]): List[Vector[Cell]] =
    parts.iterator.flatMap(_.data.iterator).map(_.cells).toList.sortBy(_.toString)

  private def cellsInOrder(parts: Seq[Partition[WideRow]]): List[Vector[Cell]] =
    parts.iterator.flatMap(_.data.iterator).map(_.cells).toList

  private def storedCount: Int =
    ScarletRuntime.get.shuffle match
      case local: LocalShuffleService => local.storedCount
      case _ => 0

  private def shuffleWrites: Int =
    ScarletRuntime.get.shuffle match
      case local: LocalShuffleService => local.writeCount
      case _ => 0

  private def broadcastWrites: Int =
    ScarletRuntime.get.broadcast match
      case local: LocalBroadcastService => local.writeCount
      case _ => 0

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

  private def longLeft: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(
        WideInput.nullableLongs("k", Array(1L, 1L, 0L, 2L, 2L), Array(true, true, false, true, true)),
        WideInput.ints("q", Array(10, 0, 7, 4, 8)),
      ),
      2,
    )

  private def longRight: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(
        WideInput.longs("k", Array(2L, 2L, 1L, 1L)),
        WideInput.nullableLongs("p", Array(5L, 0L, 100L, 7L), Array(true, false, true, true)),
      ),
      2,
    )

  private def emptyLeft: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(WideInput.ints("k", Array.empty[Int]), WideInput.ints("q", Array.empty[Int])),
      2,
    )

  private def emptyRight: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(WideInput.ints("k", Array.empty[Int]), WideInput.longs("p", Array.empty[Long])),
      2,
    )

  private val spreadKeys: Array[Int] = Array(0, 1, 2, 3)

  private def spreadLeft: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(WideInput.ints("k", spreadKeys), WideInput.ints("q", Array(10, 20, 30, 40))),
      2,
    )

  private def spreadRight: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(WideInput.ints("k", spreadKeys), WideInput.ints("p", Array(1, 2, 3, 4))),
      2,
    )

  private def strings: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(WideInput.strings("k", Array("a", "b")), WideInput.ints("q", Array(1, 2))),
      2,
    )

  private def sharedLeft: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(WideInput.ints("k", Array(0, 1)), WideInput.ints("v", Array(10, 11))),
      2,
    )

  private def sharedRight: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(WideInput.ints("k", Array(0, 1)), WideInput.ints("v", Array(20, 21))),
      2,
    )

  private def collidingLeft: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(
        WideInput.ints("id", Array(0, 1)),
        WideInput.ints("v", Array(10, 11)),
        WideInput.ints("v_2", Array(30, 31)),
      ),
      2,
    )

  private def collidingRight: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(
        WideInput.ints("id", Array(0, 1)),
        WideInput.ints("v", Array(20, 21)),
      ),
      2,
    )

  private def orderedLeft: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(WideInput.ints("k", Array(1)), WideInput.ints("q", Array(10))),
      1,
    )

  private def orderedRight: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(WideInput.ints("k", Array(1, 1)), WideInput.longs("p", Array(100L, 200L))),
      1,
    )
