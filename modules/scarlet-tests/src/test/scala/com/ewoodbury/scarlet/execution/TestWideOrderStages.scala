package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.columnar.{ColumnMetrics, CountingSink}
import com.ewoodbury.scarlet.core.*

/**
 * Option B gather stages for wide sort and limit. The miss path (columnar execution off, or a
 * key the kernel does not cover) goes through [[DAGScheduler]] and must match the
 * [[WideOrderRows]] oracle. Hits still go through [[WideRun]].
 */
class TestWideOrderStages extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private val originalConf = ScarletConf.get

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    ScarletConf.set(
      originalConf.copy(
        columnarExecution = true,
        columnarBatchSize = 8192,
        threadPoolSize = 2,
        defaultShufflePartitions = 2,
        spillEnabled = false,
      ),
    )

  override def afterEach(): Unit =
    ScarletConf.set(originalConf)
    ()

  "StageBuilder" should "accept a wide sort as a gather stage" in {
    val planned = numbers.sortColumn(0, descending = false)
    val graph = StageBuilder.buildStageGraph(planned.plan)
    val info = graph.stages(graph.finalStageId)
    info.isShuffleStage shouldBe false
    info.wideOp shouldBe Some(WideColumnSortOp(Vector((0, false))))
    info.inputSources shouldBe Seq(StageBuilder.StageOutput(StageId(0)))
    info.outputPartitioning.map(_.numPartitions) shouldBe Some(1)
  }

  it should "accept a wide limit as a gather stage" in {
    val planned = numbers.sortColumn(0, descending = false).limitColumns(2)
    val graph = StageBuilder.buildStageGraph(planned.plan)
    val info = graph.stages(graph.finalStageId)
    info.isShuffleStage shouldBe false
    info.wideOp shouldBe Some(WideColumnLimitOp(2, 0))
  }

  it should "still refuse wide join and group" in {
    val left = numbers
    val right = numbers
    val join = left.joinColumns(right, 0, 0)
    intercept[UnsupportedOperationException] {
      StageBuilder.buildStageGraph(join.plan)
    }.getMessage shouldBe "wide join is executed by WideJoinRows"
    val grouped = numbers.groupColumns(0, 1)
    intercept[UnsupportedOperationException] {
      StageBuilder.buildStageGraph(grouped.plan)
    }.getMessage shouldBe "wide group is executed by WideGroupRows"
  }

  "a wide sort miss" should "gather to one partition, stay on the kernel, and match the oracle" in {
    val planned = numbers.sortColumn(0, descending = false)
    val oracle = cellsOf(WideOrderRows.sort(sortOp(planned)))
    val sink = new CountingSink
    val staged = ColumnMetrics.withSink(sink) {
      onStages(planned)
    }
    staged.cells shouldBe oracle
    staged.partitions shouldBe 1
    sink.batchCount should be > 0L
  }

  "a wide limit miss" should "gather to one partition, stay on the kernel, and match the oracle" in {
    val planned = numbers.sortColumn(0, descending = false).limitColumns(2, 1)
    val oracle = cellsOf(WideOrderRows.limit(limitOp(planned)))
    val sink = new CountingSink
    val staged = ColumnMetrics.withSink(sink) {
      onStages(planned)
    }
    staged.cells shouldBe oracle
    staged.partitions shouldBe 1
    sink.batchCount should be > 0L
  }

  "an empty wide sort" should "return one empty partition on the stage path" in {
    val planned = emptyNumbers.sortColumn(0, descending = false)
    val staged = onStages(planned)
    staged.partitions shouldBe 1
    staged.cells shouldBe List.empty[Vector[Cell]]
  }

  "a three-key wide sort" should "match the row oracle on the stage path" in {
    val source = DistCollection.ofColumns(
      Vector(
        WideInput.ints("a", Array(1, 1, 0, 1)),
        WideInput.ints("b", Array(2, 1, 9, 1)),
        WideInput.ints("c", Array(4, 3, 1, 2)),
      ),
      2,
    )
    val plan = Plan.WideSortOp(source.plan, Vector((0, false), (1, false), (2, true)))
    val oracle = cellsOf(WideOrderRows.sort(plan))
    val staged = onStages(DistCollection(plan))
    staged.cells shouldBe oracle
    staged.partitions shouldBe 1
  }

  "a project after a sort" should "not chain onto the gather stage" in {
    val planned = numbers.sortColumn(0, descending = false).projectColumns(Vector((1, "id")))
    val graph = StageBuilder.buildStageGraph(planned.plan)
    val info = graph.stages(graph.finalStageId)
    info.wideOp shouldBe None
    info.isShuffleStage shouldBe false
    val staged = onStages(planned)
    staged.partitions shouldBe 1
    staged.cells shouldBe List(
      Vector(Cell.Int32(2)),
      Vector(Cell.Int32(3)),
      Vector(Cell.Int32(1)),
      Vector(Cell.Int32(0)),
    )
  }

  "a sort of a group" should "still use the row oracle on the miss path" in {
    val planned = numbers.groupColumns(0, 1).sortColumn(1, descending = true)
    StageBuilderWide.stageable(planned.plan) shouldBe false
    ScarletConf.set(ScarletConf.get.copy(columnarExecution = false))
    ExecutionService.get.executePartitions(planned.plan).size shouldBe 1
  }

  private def sortOp(planned: DistCollection[WideRow]): Plan.WideSortOp =
    planned.plan match
      case op: Plan.WideSortOp => op
      case other =>
        fail(s"expected WideSortOp, found ${other.getClass.getName}")

  private def limitOp(planned: DistCollection[WideRow]): Plan.WideLimitOp =
    planned.plan match
      case op: Plan.WideLimitOp => op
      case other =>
        fail(s"expected WideLimitOp, found ${other.getClass.getName}")

  private final case class Staged(cells: List[Vector[Cell]], partitions: Int)

  private def onStages(planned: DistCollection[WideRow]): Staged =
    ScarletConf.set(ScarletConf.get.copy(columnarExecution = false))
    val parts = ExecutionService.get.executePartitions(planned.plan)
    Staged(cellsOf(parts), parts.size)

  private def cellsOf(parts: Seq[Partition[WideRow]]): List[Vector[Cell]] =
    parts.iterator.flatMap(_.data.iterator).map(_.cells).toList

  private def numbers: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(
        WideInput.nullableInts("n", Array(-1, 2, 0, 0), Array(true, true, true, false)),
        WideInput.ints("id", Array(2, 1, 3, 0)),
      ),
      2,
    )

  private def emptyNumbers: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(
        WideInput.ints("n", Array.empty[Int]),
        WideInput.ints("id", Array.empty[Int]),
      ),
      2,
    )
