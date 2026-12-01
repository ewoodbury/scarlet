package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.columnar.{ColumnMetrics, CountingSink}
import com.ewoodbury.scarlet.core.*

/**
 * Option B hash-shuffle stages for wide group. The miss path (columnar execution off, or a shape
 * the kernel does not cover) goes through [[DAGScheduler]] or a lowered child and must match the
 * [[WideGroupRows]] oracle. Hits still go through [[WideRun]].
 */
class TestWideGroupStages
    extends AnyFlatSpec
    with Matchers
    with WideStageSupport
    with BeforeAndAfterEach:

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

  "StageBuilder" should "accept a wide group as a hash-shuffle stage" in {
    val planned = numbers.groupColumns(0, 1)
    val graph = StageBuilder.buildStageGraph(planned.plan)
    val info = graph.stages(graph.finalStageId)
    info.isShuffleStage shouldBe true
    info.wideOp match
      case Some(WideColumnGroupOp(keys, measures, fields, meta)) =>
        keys shouldBe Vector(0)
        measures shouldBe Vector(Measure.Sum(1), Measure.Min(1), Measure.Max(1))
        fields.map(_.name) shouldBe Vector("n", "q")
        meta.kind shouldBe WideOpKind.GroupByKey
        meta.numPartitions shouldBe 2
      case other =>
        fail(s"expected WideColumnGroupOp, found $other")
    info.outputPartitioning shouldBe Some(PartitioningInfo.unknown(1))
  }

  it should "accept a wide join as a stageable child of a group" in {
    val planned = numbers.joinColumns(partners, 0, 0).groupColumns(0, 1)
    StageBuilderWide.stageable(planned.plan) shouldBe true
    noException should be thrownBy StageBuilder.buildStageGraph(planned.plan)
  }

  "a wide group miss" should "stay on the kernel, match the oracle, and use the same partition width as the hit path" in {
    val planned = numbers.groupColumns(0, 1)
    val oracle = cellsUnordered(WideGroupRows.partitions(groupOp(planned)))
    val sink = new CountingSink
    val staged = ColumnMetrics.withSink(sink) {
      onStages(planned)
    }
    ScarletConf.set(ScarletConf.get.copy(columnarExecution = true))
    val hit = ExecutionService.get.executePartitions(planned.plan)
    staged.cells shouldBe oracle
    staged.partitions shouldBe hit.size
  }

  it should "keep unknown(1) on a follow-on operator and repartition by actually shuffling" in {
    val grouped = numbers.groupColumns(0, 1)
    val filtered = grouped.filterColumn(0, ColumnCompare(CompareOp.Eq, ColumnLiteral.Int32(1)))
    val graph = StageBuilder.buildStageGraph(filtered.plan)
    graph.stages(graph.finalStageId).outputPartitioning shouldBe Some(PartitioningInfo.unknown(1))
    ScarletConf.set(ScarletConf.get.copy(columnarExecution = true))
    onStages(filtered).partitions shouldBe ExecutionService.get
      .executePartitions(filtered.plan)
      .size

    val widened = grouped.repartition(2)
    val widenedGraph = StageBuilder.buildStageGraph(widened.plan)
    widenedGraph.stages(widenedGraph.finalStageId).outputPartitioning shouldBe Some(
      PartitioningInfo.unknown(2),
    )
    widenedGraph
      .stages(widenedGraph.finalStageId)
      .outputPartitioning
      .map(_.isHashPartitioned(2)) shouldBe Some(false)
    ScarletConf.set(ScarletConf.get.copy(columnarExecution = false))
    ExecutionService.get.executePartitions(widened.plan).size shouldBe 2
  }

  "a string-key wide group miss" should "match the oracle on both paths" in {
    val planned = strings.groupColumns(0, 1)
    bothPaths(planned)
  }

  "a long-key wide group miss" should "match the oracle on both paths" in {
    val planned = longs.groupColumns(0, 1)
    bothPaths(planned)
  }

  "a two-key wide group" should "match the oracle on both paths" in {
    val planned = twoKeys.groupColumns(0, 1, 2)
    bothPaths(planned)
  }

  "a null group key" should "be dropped and match the oracle on both paths" in {
    bothPaths(numbers.groupColumns(0, 1))
  }

  "an empty wide group" should "return empty partitions with a count column on the miss path" in {
    val planned = emptyNumbers.groupColumns(0, 1)
    ScarletConf.set(ScarletConf.get.copy(columnarExecution = true))
    val hit = ExecutionService.get.executePartitions(planned.plan)
    ScarletConf.set(ScarletConf.get.copy(columnarExecution = false))
    val parts = ExecutionService.get.executePartitions(planned.plan)
    parts.size shouldBe hit.size
    cellsUnordered(parts) shouldBe List.empty[Vector[Cell]]
  }

  "a decimal-measure group" should "match the oracle on both paths" in {
    val planned =
      decimals.groupColumns(Vector(0), Vector(Measure.Sum(1)))
    ColumnarPlanner.lower(planned.plan).isDefined shouldBe true
    bothPaths(planned)
  }

  "a decimal-key group" should "be refused without crashing the kernel" in {
    val planned =
      DistCollection(Plan.WideGroupOp(decimals.plan, Vector(1), Vector(Measure.Sum(0))))
    ColumnarPlanner.lower(planned.plan).isDefined shouldBe false
    val thrown = the[IllegalArgumentException] thrownBy {
      ExecutionService.get.executePartitions(planned.plan)
    }
    thrown.getMessage should include("do not group")
    val oracle = the[IllegalArgumentException] thrownBy {
      WideGroupRows.partitions(groupOp(planned))
    }
    oracle.getMessage shouldBe thrown.getMessage
  }

  "a group of a lowerable filter" should "keep the child columnar" in {
    val filtered =
      numbers.filterColumn(1, ColumnCompare(CompareOp.Ne, ColumnLiteral.Int32(0)))
    val planned = filtered.groupColumns(0, 1)
    ColumnarPlanner.lower(filtered.plan).isDefined shouldBe true
    val oracle = cellsUnordered(WideGroupRows.partitions(groupOp(planned)))
    val sink = new CountingSink
    val parts = ColumnMetrics.withSink(sink) {
      ExecutionService.get.executePartitions(planned.plan)
    }
    cellsUnordered(parts) shouldBe oracle
    parts.size shouldBe ScarletConf.get.defaultShufflePartitions
    sink.batchCount should be > 0L
  }

  "a wide group miss" should "release shuffle data at the end of the job" in {
    val planned = numbers.groupColumns(0, 1)
    onStages(planned)
    storedCount shouldBe 0
  }

  "a miss across shuffle partitions" should "match the oracle as a bag" in {
    ScarletConf.set(ScarletConf.get.copy(defaultShufflePartitions = 4))
    val planned = spreadKeys.groupColumns(0, 1)
    val used = spreadKeyValues.map(key => Math.floorMod(key, 4)).toSet
    used.size should be > 1
    val oracle = cellsInOrder(WideGroupRows.partitions(groupOp(planned)))
    oracle.map(_.headOption) shouldBe List(
      Some(Cell.Int32(0)),
      Some(Cell.Int32(1)),
      Some(Cell.Int32(2)),
      Some(Cell.Int32(3)),
    )
    bothPathsInOrder(planned) shouldBe oracle
  }

  it should "match the oracle as a bag when some slices are empty" in {
    ScarletConf.set(ScarletConf.get.copy(defaultShufflePartitions = 4))
    val planned = sparseKeys.groupColumns(0, 1)
    val used = sparseKeyValues.map(key => Math.floorMod(key, 4)).toSet
    used.size should be > 1
    used.size should be < 4
    val oracle = cellsInOrder(WideGroupRows.partitions(groupOp(planned)))
    oracle.map(_.headOption) shouldBe List(Some(Cell.Int32(0)), Some(Cell.Int32(2)))
    bothPathsInOrder(planned) shouldBe oracle
  }

  "an empty global group miss" should "emit one row once across shuffle partitions" in {
    ScarletConf.set(ScarletConf.get.copy(defaultShufflePartitions = 4))
    val planned = emptyNumbers.groupColumns(Vector.empty, Vector(Measure.Sum(1)))
    val oracle = cellsInOrder(WideGroupRows.partitions(groupOp(planned)))
    oracle.size shouldBe 1
    bothPathsInOrder(planned) shouldBe oracle
  }

  "a global group miss" should "emit exactly one row" in {
    ScarletConf.set(ScarletConf.get.copy(defaultShufflePartitions = 4))
    val planned = numbers.groupColumns(Vector.empty, Vector(Measure.Sum(1)))
    val oracle = cellsInOrder(WideGroupRows.partitions(groupOp(planned)))
    oracle.size shouldBe 1
    bothPathsInOrder(planned) shouldBe oracle
  }

  private final case class Staged(cells: List[Vector[Cell]], partitions: Int)

  private def onStages(planned: DistCollection[WideRow]): Staged =
    ScarletConf.set(ScarletConf.get.copy(columnarExecution = false))
    val parts = ExecutionService.get.executePartitions(planned.plan)
    Staged(cellsUnordered(parts), parts.size)

  private def bothPaths(planned: DistCollection[WideRow]): List[Vector[Cell]] =
    val oracle = cellsUnordered(WideGroupRows.partitions(groupOp(planned)))
    ScarletConf.set(ScarletConf.get.copy(columnarExecution = true))
    val columnar = cellsUnordered(ExecutionService.get.executePartitions(planned.plan))
    columnar shouldBe oracle
    ScarletConf.set(ScarletConf.get.copy(columnarExecution = true))
    val hit = ExecutionService.get.executePartitions(planned.plan)
    val staged = onStages(planned)
    staged.cells shouldBe oracle
    staged.partitions shouldBe hit.size
    columnar

  /**
   * Hit-path and miss-path group order are both partition-major, not global first-seen. Compare
   * bags and require the same partition width on both paths.
   */
  private def bothPathsInOrder(planned: DistCollection[WideRow]): List[Vector[Cell]] =
    val oracle = cellsInOrder(WideGroupRows.partitions(groupOp(planned)))
    ScarletConf.set(ScarletConf.get.copy(columnarExecution = true))
    val hit = ExecutionService.get.executePartitions(planned.plan)
    cellsUnordered(hit).sortBy(_.toString) shouldBe cellsUnordered(
      WideGroupRows.partitions(groupOp(planned)),
    ).sortBy(_.toString)
    ScarletConf.set(ScarletConf.get.copy(columnarExecution = false))
    val staged = ExecutionService.get.executePartitions(planned.plan)
    cellsUnordered(staged).sortBy(_.toString) shouldBe cellsUnordered(
      WideGroupRows.partitions(groupOp(planned)),
    ).sortBy(_.toString)
    staged.size shouldBe hit.size
    oracle

  private def numbers: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(
        WideInput.nullableInts("n", Array(1, 0, 1, 2), Array(true, false, true, true)),
        WideInput.ints("q", Array(10, 99, 1, 4)),
      ),
      2,
    )

  private def partners: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(WideInput.ints("n", Array(1, 2)), WideInput.ints("p", Array(7, 8))),
      2,
    )

  private def emptyNumbers: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(
        WideInput.ints("n", Array.empty[Int]),
        WideInput.ints("q", Array.empty[Int]),
      ),
      2,
    )

  private def strings: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(
        WideInput.nullableStrings("s", Array("a", "b", "a", ""), Array(true, true, true, false)),
        WideInput.ints("q", Array(1, 2, 3, 4)),
      ),
      2,
    )

  private def longs: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(
        WideInput.longs("k", Array(1L, 2L, 1L, 3L)),
        WideInput.longs("q", Array(10L, 4L, 1L, 7L)),
      ),
      2,
    )

  private def twoKeys: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(
        WideInput.ints("a", Array(1, 1, 0, 1)),
        WideInput.ints("b", Array(2, 1, 9, 2)),
        WideInput.ints("q", Array(4, 3, 1, 2)),
      ),
      2,
    )

  private val spreadKeyValues: Array[Int] = Array(0, 1, 2, 3, 0, 1, 2, 3)

  private def spreadKeys: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(
        WideInput.ints("n", spreadKeyValues),
        WideInput.ints("q", Array(1, 2, 3, 4, 10, 20, 30, 40)),
      ),
      2,
    )

  private val sparseKeyValues: Array[Int] = Array(0, 2, 0, 2)

  private def sparseKeys: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(
        WideInput.ints("n", sparseKeyValues),
        WideInput.ints("q", Array(1, 2, 10, 20)),
      ),
      2,
    )

  private def decimals: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(
        WideInput.ints("n", Array(1, 1, 2, 2)),
        WideInput.decimals("v", 4, 2, Array(100L, 50L, 25L, 75L)),
      ),
      2,
    )
