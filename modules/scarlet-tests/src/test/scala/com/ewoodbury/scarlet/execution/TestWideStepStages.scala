package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*

/**
 * Option B narrow stages for a wide filter, compute, or project above a join, group, or sort. The
 * miss path must match the [[WideStepRows]] / [[WideProjectRows]] oracle. Hits still go through
 * [[WideRun]].
 */
class TestWideStepStages extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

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

  "StageBuilder" should "put a filter after a hash join on a new narrow stage" in {
    val planned = left
      .hashJoinColumns(right, 0, 0)
      .filterColumn(1, ColumnCompare(CompareOp.Ne, ColumnLiteral.Int32(0)))
    StageBuilderWide.stageable(planned.plan) shouldBe true
    assertNarrowAfter(planned, "expected a join shuffle under the filter") { info =>
      info.isShuffleStage shouldBe true
    }
  }

  it should "not chain a filter onto a broadcast join stage" in {
    val planned = left
      .broadcastJoinColumns(right, 0, 0)
      .filterColumn(1, ColumnCompare(CompareOp.Ne, ColumnLiteral.Int32(0)))
    StageBuilderWide.stageable(planned.plan) shouldBe true
    assertNarrowAfter(planned, "expected a broadcast join under the filter") { info =>
      info.isShuffleStage shouldBe false
      info.wideOp match
        case Some(op: WideColumnJoinOp) => op.broadcast shouldBe true
        case other => fail(s"expected a broadcast WideColumnJoinOp, found $other")
    }
  }

  "a filter after a broadcast join miss" should "match the oracle on both paths" in {
    val planned = left
      .broadcastJoinColumns(right, 0, 0)
      .filterColumn(1, ColumnCompare(CompareOp.Ne, ColumnLiteral.Int32(0)))
    bothPaths(planned, WideStepRows.filter(filterOp(planned)))
  }

  it should "put a compute after a hash join on a new narrow stage" in {
    val planned = left.hashJoinColumns(right, 0, 0).compute(ColumnExpr.Add(0, 1), "s")
    StageBuilderWide.stageable(planned.plan) shouldBe true
    assertNarrowAfter(planned, "expected a join shuffle under the compute") { info =>
      info.isShuffleStage shouldBe true
    }
  }

  it should "put a project after a group on a new narrow stage" in {
    val planned = numbers.groupColumns(0, 1).projectColumns(Vector((0, "n"), (1, "total")))
    StageBuilderWide.stageable(planned.plan) shouldBe true
    assertNarrowAfter(planned, "expected a group shuffle under the project") { info =>
      info.isShuffleStage shouldBe true
    }
  }

  "a filter after a hash join miss" should "match the oracle on both paths" in {
    val planned = left
      .hashJoinColumns(right, 0, 0)
      .filterColumn(1, ColumnCompare(CompareOp.Ne, ColumnLiteral.Int32(0)))
    bothPaths(planned, WideStepRows.filter(filterOp(planned)))
  }

  "a compute after a hash join miss" should "match the oracle on both paths" in {
    val planned = left.hashJoinColumns(right, 0, 0).compute(ColumnExpr.Add(0, 1), "s")
    bothPaths(planned, WideStepRows.compute(computeOp(planned)))
  }

  "a project after a group miss" should "match the oracle on both paths" in {
    val planned = numbers.groupColumns(0, 1).projectColumns(Vector((0, "n"), (1, "total")))
    bothPaths(planned, WideProjectRows.over(projectOp(planned).source, projectOp(planned).spec))
  }

  "a project after a sort miss" should "match the oracle on both paths" in {
    val planned = numbers.sortColumn(0, descending = false).projectColumns(Vector((1, "id")))
    bothPaths(planned, WideProjectRows.over(projectOp(planned).source, projectOp(planned).spec))
  }

  "a shared non-key name" should "keep both columns under a filter and match the oracle" in {
    val planned = sharedLeft
      .hashJoinColumns(sharedRight, 0, 0)
      .filterColumn(0, ColumnCompare(CompareOp.Ge, ColumnLiteral.Int32(0)))
    StageBuilderWide.stageable(planned.plan) shouldBe true
    val oracle = WideStepRows.filter(filterOp(planned))
    bothPaths(planned, oracle)
    fieldNames(onStages(planned).parts) shouldBe Vector("k", "v", "v")
  }

  "a left (id, v, v_2) joined to (id, v)" should "keep the original names under a project" in {
    val planned =
      collidingLeft.hashJoinColumns(collidingRight, 0, 0).projectColumns(Vector((0, "id"), (1, "v")))
    StageBuilderWide.stageable(planned.plan) shouldBe true
    val oracle = WideProjectRows.over(projectOp(planned).source, projectOp(planned).spec)
    bothPaths(planned, oracle)
    fieldNames(onStages(planned).parts) shouldBe Vector("id", "v")
  }

  it should "keep the original names under a filter and match the oracle checksum when columnar is off" in {
    val planned = collidingLeft
      .hashJoinColumns(collidingRight, 0, 0)
      .filterColumn(1, ColumnCompare(CompareOp.Ge, ColumnLiteral.Int32(0)))
    StageBuilderWide.stageable(planned.plan) shouldBe true
    checksumOff(planned, WideStepRows.filter(filterOp(planned)))
    fieldNames(onStages(planned).parts) shouldBe Vector("id", "v", "v_2", "v")
  }

  it should "keep the original names under a compute and match the oracle checksum when columnar is off" in {
    val planned =
      collidingLeft.hashJoinColumns(collidingRight, 0, 0).compute(ColumnExpr.Add(0, 1), "s")
    checksumOff(planned, WideStepRows.compute(computeOp(planned)))
    fieldNames(onStages(planned).parts) shouldBe Vector("id", "v", "v_2", "v", "s")
  }

  "a group of a colliding-name join" should "match the oracle checksum when columnar is off" in {
    val planned = collidingLeft.hashJoinColumns(collidingRight, 0, 0).groupColumns(0, 1)
    checksumOff(planned, WideGroupRows.partitions(groupOp(planned)))
  }

  "a sort of a colliding-name join" should "match the oracle checksum when columnar is off" in {
    val planned =
      collidingLeft.hashJoinColumns(collidingRight, 0, 0).sortColumn(0, descending = false)
    checksumOff(planned, WideOrderRows.sort(sortOp(planned)), ordered = true)
  }

  "a group of a filter above a broadcast join" should "match the oracle checksum when columnar is off" in {
    val planned = left
      .broadcastJoinColumns(right, 0, 0)
      .filterColumn(1, ColumnCompare(CompareOp.Ne, ColumnLiteral.Int32(0)))
      .groupColumns(0, 1)
    checksumOff(planned, WideGroupRows.partitions(groupOp(planned)))
  }

  "a sort of a filter above a broadcast join" should "match the oracle checksum when columnar is off" in {
    val planned = left
      .broadcastJoinColumns(right, 0, 0)
      .filterColumn(1, ColumnCompare(CompareOp.Ne, ColumnLiteral.Int32(0)))
      .sortColumn(0, descending = false)
    checksumOff(planned, WideOrderRows.sort(sortOp(planned)), ordered = true)
  }

  "a join of a filter above a broadcast join" should "match the oracle checksum when columnar is off" in {
    val filtered = left
      .broadcastJoinColumns(right, 0, 0)
      .filterColumn(1, ColumnCompare(CompareOp.Ne, ColumnLiteral.Int32(0)))
    val planned = filtered.hashJoinColumns(more, 0, 0)
    checksumOff(planned, WideJoinRows.partitions(joinOp(planned)))
  }

  "a disallowed compare above a join" should "throw the oracle IAE when columnar is off" in {
    val planned = left
      .hashJoinColumns(right, 0, 0)
      .filterColumn(1, ColumnCompare(CompareOp.Eq, ColumnLiteral.Utf8("x")))
    expectFilterIae(planned)
  }

  "a disallowed compare above a group" should "throw the oracle IAE when columnar is off" in {
    val planned =
      numbers.groupColumns(0, 1).filterColumn(0, ColumnCompare(CompareOp.Eq, ColumnLiteral.Utf8("x")))
    expectFilterIae(planned)
  }

  private def assertNarrowAfter(
      planned: DistCollection[WideRow],
      message: String,
  )(checkParent: StageBuilder.StageInfo => Unit): Unit =
    val graph = StageBuilder.buildStageGraph(planned.plan)
    val info = graph.stages(graph.finalStageId)
    info.isShuffleStage shouldBe false
    info.wideOp.isDefined shouldBe false
    val parents = info.inputSources.collect { case StageBuilder.StageOutput(id) =>
      graph.stages(id)
    }
    if parents.isEmpty then fail(message)
    parents.foreach(checkParent)

  private def checksumOff(
      planned: DistCollection[WideRow],
      oracleParts: Seq[Partition[WideRow]],
      ordered: Boolean = false,
  ): Unit =
    ScarletConf.set(ScarletConf.get.copy(columnarExecution = false))
    val staged = ExecutionService.get.executePartitions(planned.plan)
    val stagedSum = PlanParity.checksumCells(cellsInOrder(staged), ordered)
    val oracleSum = PlanParity.checksumCells(cellsInOrder(oracleParts), ordered)
    stagedSum shouldBe oracleSum

  private def expectFilterIae(planned: DistCollection[WideRow]): Unit =
    ScarletConf.set(ScarletConf.get.copy(columnarExecution = false))
    val expected = intercept[IllegalArgumentException] {
      val _ = WideStepRows.filter(filterOp(planned))
    }
    val thrown = intercept[IllegalArgumentException] {
      val _ = ExecutionService.get.executePartitions(planned.plan)
    }
    thrown.getMessage shouldBe expected.getMessage

  private def cellsInOrder(parts: Seq[Partition[WideRow]]): Seq[Vector[Cell]] =
    parts.iterator.flatMap(_.data.iterator).map(_.cells).toSeq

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

  private def filterOp(planned: DistCollection[WideRow]): Plan.WideFilterOp =
    planned.plan match
      case op: Plan.WideFilterOp => op
      case other => fail(s"expected WideFilterOp, found $other")

  private def computeOp(planned: DistCollection[WideRow]): Plan.WideComputeOp =
    planned.plan match
      case op: Plan.WideComputeOp => op
      case other => fail(s"expected WideComputeOp, found $other")

  private def projectOp(planned: DistCollection[WideRow]): Plan.WideProjectOp =
    planned.plan match
      case op: Plan.WideProjectOp => op
      case other => fail(s"expected WideProjectOp, found $other")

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

  private final case class Staged(
      cells: List[Vector[Cell]],
      partitions: Int,
      parts: Seq[Partition[WideRow]],
  )

  private def onStages(planned: DistCollection[WideRow]): Staged =
    ScarletConf.set(ScarletConf.get.copy(columnarExecution = false))
    val parts = ExecutionService.get.executePartitions(planned.plan)
    Staged(cellsOf(parts), parts.size, parts)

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

  private def numbers: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(
        WideInput.nullableInts("n", Array(-1, 2, 0, 0), Array(true, true, true, false)),
        WideInput.ints("id", Array(2, 1, 3, 0)),
      ),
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
