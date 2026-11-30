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
    info.wideOp match
      case Some(WideColumnSortOp(keys, fields)) =>
        keys shouldBe Vector((0, false))
        fields.map(_.name) shouldBe Vector("n", "id")
      case other => fail(s"expected WideColumnSortOp, found $other")
    info.inputSources shouldBe Seq(StageBuilder.StageOutput(StageId(0)))
    info.outputPartitioning.map(_.numPartitions) shouldBe Some(1)
  }

  it should "accept a wide limit as a gather stage" in {
    val planned = numbers.sortColumn(0, descending = false).limitColumns(2)
    val graph = StageBuilder.buildStageGraph(planned.plan)
    val info = graph.stages(graph.finalStageId)
    info.isShuffleStage shouldBe false
    info.wideOp match
      case Some(WideColumnLimitOp(count, skip, fields)) =>
        count shouldBe 2
        skip shouldBe 0
        fields.map(_.name) shouldBe Vector("n", "id")
      case other => fail(s"expected WideColumnLimitOp, found $other")
  }

  it should "accept a sort of a wide join as a gather after a hash-shuffle" in {
    val planned = numbers.joinColumns(partners, 0, 0).sortColumn(0, descending = false)
    StageBuilderWide.stageable(planned.plan) shouldBe true
    val graph = StageBuilder.buildStageGraph(planned.plan)
    val info = graph.stages(graph.finalStageId)
    info.isShuffleStage shouldBe false
    info.outputPartitioning.map(_.numPartitions) shouldBe Some(1)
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

  "an empty wide sort" should "return one empty WideColumns partition on the stage path" in {
    val planned = emptyNumbers.sortColumn(0, descending = false)
    ScarletConf.set(ScarletConf.get.copy(columnarExecution = false))
    val parts = ExecutionService.get.executePartitions(planned.plan)
    parts.size shouldBe 1
    cellsOf(parts) shouldBe List.empty[Vector[Cell]]
    parts.headOption match
      case Some(part) =>
        part.data match
          case columns: WideColumns =>
            columns.fields.map(_.name) shouldBe Vector("n", "id")
            columns.length shouldBe 0
          case other =>
            fail(s"expected WideColumns, found ${other.getClass.getName}")
      case None =>
        fail("expected one partition")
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
    info.wideOp.isDefined shouldBe false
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

  "a sort of a group" should "be stageable and still gather to one partition" in {
    val planned = numbers.groupColumns(0, 1).sortColumn(1, descending = true)
    StageBuilderWide.stageable(planned.plan) shouldBe true
    ScarletConf.set(ScarletConf.get.copy(columnarExecution = false))
    ExecutionService.get.executePartitions(planned.plan).size shouldBe 1
  }

  "a two-key sort with a Float64 second key" should "match the oracle on both paths" in {
    val planned = DistCollection(
      Plan.WideSortOp(
        intFloat.plan,
        Vector((0, false), (1, false)),
      ),
    )
    ColumnarPlanner.lower(planned.plan).isDefined shouldBe false
    bothPaths(planned)
  }

  "a two-key sort of two Float64 columns" should "match the oracle on both paths" in {
    val planned = DistCollection(
      Plan.WideSortOp(
        floatFloat.plan,
        Vector((0, false), (1, false)),
      ),
    )
    ColumnarPlanner.lower(planned.plan).isDefined shouldBe false
    bothPaths(planned)
  }

  "a decimal-key sort of a lowerable filter" should "keep the child columnar" in {
    val filtered =
      decimals.filterColumn(0, ColumnCompare(CompareOp.Ne, ColumnLiteral.Int32(0)))
    val planned = DistCollection(Plan.WideSortOp(filtered.plan, Vector((1, false))))
    ColumnarPlanner.lower(planned.plan).isDefined shouldBe false
    ColumnarPlanner.lower(filtered.plan).isDefined shouldBe true
    val oracle = cellsOf(WideOrderRows.sort(sortOp(planned)))
    val sink = new CountingSink
    val parts = ColumnMetrics.withSink(sink) {
      ExecutionService.get.executePartitions(planned.plan)
    }
    cellsOf(parts) shouldBe oracle
    parts.size shouldBe 1
    sink.batchCount should be > 0L
  }

  "LIMIT 0" should "return one empty partition and match the oracle" in {
    val planned = numbers.sortColumn(0, descending = false).limitColumns(0)
    val oracle = cellsOf(WideOrderRows.limit(limitOp(planned)))
    val staged = onStages(planned)
    staged.cells shouldBe oracle
    staged.cells shouldBe List.empty[Vector[Cell]]
    staged.partitions shouldBe 1
  }

  "an OFFSET past the end" should "return one empty partition and match the oracle" in {
    val planned = numbers.sortColumn(0, descending = false).limitColumns(2, 8)
    val oracle = cellsOf(WideOrderRows.limit(limitOp(planned)))
    val staged = onStages(planned)
    staged.cells shouldBe oracle
    staged.cells shouldBe List.empty[Vector[Cell]]
    staged.partitions shouldBe 1
  }

  "an OFFSET with an unbounded limit" should "keep the tail and match the oracle" in {
    val planned = numbers.sortColumn(0, descending = false).limitColumns(Int.MaxValue, 1)
    val oracle = cellsOf(WideOrderRows.limit(limitOp(planned)))
    val staged = onStages(planned)
    staged.cells shouldBe oracle
    staged.cells.size shouldBe 3
    staged.partitions shouldBe 1
  }

  "a descending sort with nulls" should "keep nulls last and match the oracle on both paths" in {
    bothPaths(numbers.sortColumn(0, descending = true))
  }

  "a decimal-key sort" should "match the oracle on both paths" in {
    val planned = DistCollection(Plan.WideSortOp(decimals.plan, Vector((1, true))))
    bothPaths(planned)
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

  private def bothPaths(planned: DistCollection[WideRow]): List[Vector[Cell]] =
    val oracle = cellsOf(WideOrderRows.sort(sortOp(planned)))
    ScarletConf.set(ScarletConf.get.copy(columnarExecution = true))
    val columnar = cellsOf(ExecutionService.get.executePartitions(planned.plan))
    columnar shouldBe oracle
    val staged = onStages(planned)
    staged.cells shouldBe oracle
    staged.partitions shouldBe 1
    columnar

  private def intFloat: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(
        WideInput.ints("n", Array(1, 0, 1, 0)),
        WideInput.doubles("x", Array(2.0, 1.0, 0.5, 3.0)),
      ),
      2,
    )

  private def floatFloat: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(
        WideInput.doubles("a", Array(1.0, 0.0, 1.0, 0.0)),
        WideInput.doubles("b", Array(2.0, 1.0, 0.5, 3.0)),
      ),
      2,
    )

  private def decimals: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(
        WideInput.ints("n", Array(1, 0, 2, 0)),
        WideInput.decimals("v", 4, 2, Array(100L, 200L, -50L, 0L)),
      ),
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

  private def partners: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(WideInput.ints("n", Array(-1, 2)), WideInput.ints("rid", Array(8, 9))),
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
