package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.columnar.{ColumnMetrics, CountingSink}
import com.ewoodbury.scarlet.core.{Partition, ScarletConf}
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/**
 * Guards QueryContext plumbing. These assertions fail if an explicit context is ignored and the
 * code still reads only the process globals, or if the compatibility default snapshots conf or
 * runtime instead of reading them live.
 */
class TestQueryContext extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private val original = ScarletConf.get

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    ScarletConf.set(original)

  override def afterEach(): Unit =
    ScarletRuntime.get.shuffle.clear()
    ScarletConf.set(original)
    ()

  "QueryContext.compatibility" should "read ScarletConf live, not as a snapshot" in {
    val query = QueryContext.compatibility
    val first = query.conf.defaultShufflePartitions
    ScarletConf.set(original.copy(defaultShufflePartitions = first + 3))
    query.conf.defaultShufflePartitions shouldBe first + 3
  }

  it should "expose the current runtime components and the installed metrics sink" in {
    val query = QueryContext.compatibility
    val runtime = ScarletRuntime.get
    query.scheduler shouldBe theSameInstanceAs(runtime.scheduler)
    query.shuffle shouldBe theSameInstanceAs(runtime.shuffle)
    query.partitioner shouldBe theSameInstanceAs(runtime.partitioner)
    query.broadcast shouldBe theSameInstanceAs(runtime.broadcast)
    query.metrics shouldBe theSameInstanceAs(ColumnMetrics.sink)
    val sink = new CountingSink
    val previous = ColumnMetrics.install(sink)
    try query.metrics shouldBe theSameInstanceAs(sink)
    finally ColumnMetrics.restore(previous)
  }

  it should "allocate a distinct job id per compatibility context" in {
    QueryContext.compatibility.jobId should not be QueryContext.compatibility.jobId
  }

  it should "surface spill settings from the current conf" in {
    val query = QueryContext.compatibility
    query.spill.enabled shouldBe query.conf.spillEnabled
    query.spill.budgetBytes shouldBe query.conf.spillBudgetBytes
    query.spill.directory shouldBe query.conf.spillDirectory
    query.spill.maxFiles shouldBe query.conf.spillMaxFiles
    query.spill.maxBytes shouldBe query.conf.spillMaxBytes
    query.spill.fanIn shouldBe query.conf.spillFanIn
  }

  "ColumnarPlanner.lower" should "honor an explicit context's columnarExecution flag" in {
    ScarletConf.set(original.copy(columnarExecution = true))
    val plan = DistCollection(Seq(1, 2, 3), 1).map(_ + 1).plan
    ColumnarPlanner.lower(plan).isDefined shouldBe true
    val query = QueryContext.of(original.copy(columnarExecution = false), ScarletRuntime.get)
    ColumnarPlanner.lower(plan, query) shouldBe Option.empty[PhysicalOp]
    ColumnarPlanner.tryRun(plan, query) shouldBe Option.empty[Seq[Partition[Int]]]
    // The process-global flag is still on, so the no-context overload is unchanged.
    ColumnarPlanner.lower(plan).isDefined shouldBe true
  }

  "StageBuilder" should "use defaultShufflePartitions from the explicit context" in {
    ScarletConf.set(original.copy(columnarExecution = false, defaultShufflePartitions = 4))
    val plan = DistCollection(Seq(1, 2, 2, 3, 1), 2).distinct().plan
    val query = QueryContext.of(
      ScarletConf.get.copy(defaultShufflePartitions = 7),
      ScarletRuntime.get,
    )
    shuffleWidth(StageBuilder.buildStageGraph(plan, query)) shouldBe 7
    shuffleWidth(StageBuilder.buildStageGraph(plan)) shouldBe 4
  }

  "DefaultExecutionService" should "execute a row distinct at the context shuffle width" in {
    ScarletConf.set(original.copy(columnarExecution = false, defaultShufflePartitions = 4))
    val plan = DistCollection(Seq(1, 2, 2, 3, 1, 4), 2).distinct().plan
    val service = new DefaultExecutionService()
    service.executePartitions(plan).size shouldBe 4
    val query = QueryContext.of(
      ScarletConf.get.copy(defaultShufflePartitions = 7),
      ScarletRuntime.get,
    )
    val parts = service.executePartitions(plan, query)
    parts.size shouldBe 7
    parts.flatMap(_.data).toSet shouldBe Set(1, 2, 3, 4)
    // The global default is unchanged, so a no-context action still uses 4 partitions.
    service.executePartitions(plan).size shouldBe 4
  }

  private def shuffleWidth(graph: StageBuilder.StageGraph): Int =
    val widths = graph.stages.values.flatMap { info =>
      info.wideOp.collect { case DistinctWideOp(meta) => meta.numPartitions }
    }.toSet
    widths should have size 1
    widths.headOption.getOrElse(fail("expected a distinct shuffle width"))
