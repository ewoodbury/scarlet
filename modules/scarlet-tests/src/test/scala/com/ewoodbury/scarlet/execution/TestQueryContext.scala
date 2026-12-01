package com.ewoodbury.scarlet.execution

import java.io.IOException
import java.nio.file.Files
import java.util.concurrent.atomic.AtomicInteger

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.columnar.{ColumnMetrics, CountingSink, SpillStore, WideExchange}
import com.ewoodbury.scarlet.core.{Partition, PartitionId, Plan, ScarletConf, WideInput}
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.runtime.api.{RunnableTask, ShuffleService}
import com.ewoodbury.scarlet.runtime.local.LocalBroadcastService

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

  it should "resolve runtime components once at creation" in {
    val originalRuntime = ScarletRuntime.get
    val query = QueryContext.compatibility
    val replacement = originalRuntime.copy(broadcast = new LocalBroadcastService)
    ScarletRuntime.set(replacement)
    try
      query.broadcast shouldBe theSameInstanceAs(originalRuntime.broadcast)
    finally ScarletRuntime.set(originalRuntime)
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

  "WideRun" should "spill a hash join from the query conf when the process global is off" in {
    val dir = Files.createTempDirectory("scarlet-wide-spill")
    ScarletConf.set(
      original.copy(
        columnarExecution = true,
        spillEnabled = false,
        spillBudgetBytes = 1L,
        spillDirectory = dir.toString,
        defaultShufflePartitions = 2,
      ),
    )
    val left = DistCollection.ofColumns(
      Vector(WideInput.ints("k", Array(1, 2)), WideInput.longs("v", Array(10L, 20L))),
      1,
    )
    val right = DistCollection.ofColumns(
      Vector(WideInput.ints("k", Array(2, 3)), WideInput.longs("p", Array(7L, 8L))),
      1,
    )
    val op = ColumnarPlanner.lower(left.hashJoinColumns(right, 0, 0).plan).getOrElse {
      fail("expected the hash join to lower")
    }
    WideExchange.resetForTest()
    try
      val quiet = QueryContext.of(ScarletConf.get, ScarletRuntime.get)
      val _ = WideRun.partitions(op, quiet)
      WideExchange.filesWrittenForTest shouldBe 0L
      WideExchange.resetForTest()
      val query = QueryContext.of(ScarletConf.get.copy(spillEnabled = true), ScarletRuntime.get)
      val _ = WideRun.partitions(op, query)
      WideExchange.filesWrittenForTest should be > 0L
    finally
      WideExchange.resetForTest()
      ScarletConf.set(original)
      SpillStore.listForTest(dir).foreach { path =>
        val _ = Files.deleteIfExists(path)
      }
      val _ = Files.deleteIfExists(dir)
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

  it should "mint exactly one job id per public action" in {
    val service = new DefaultExecutionService()
    val numbers = DistCollection(Seq(1, 2, 3), 1)
    def minted(run: => Unit): Long =
      val before = QueryContext.compatibility.jobId.toLong
      run
      QueryContext.compatibility.jobId.toLong - before

    minted { val _ = service.execute(numbers.map(_ + 1).plan) } shouldBe 2L
    minted { val _ = service.count(numbers.plan) } shouldBe 2L
    minted { val _ = service.take(numbers.plan, 2) } shouldBe 2L
    minted { val _ = service.sumInt(numbers.plan) } shouldBe 2L
  }

  it should "execute a columnar distinct at the context shuffle width" in {
    ScarletConf.set(original.copy(columnarExecution = true, defaultShufflePartitions = 4))
    val plan = DistCollection(Seq(1, 2, 2, 3, 1, 4), 2).distinct().plan
    ColumnarPlanner.lower(plan).map(_.shape) shouldBe Some("Dedupe(Exchange(Scan))")
    val service = new DefaultExecutionService()
    service.executePartitions(plan).size shouldBe 4
    val query = QueryContext.of(
      ScarletConf.get.copy(defaultShufflePartitions = 7),
      ScarletRuntime.get,
    )
    val parts = service.executePartitions(plan, query)
    parts.size shouldBe 7
    parts.flatMap(_.data).toSet shouldBe Set(1, 2, 3, 4)
    service.executePartitions(plan).size shouldBe 4
  }

  it should "use the context shuffle width for a mixed join and cogroup" in {
    ScarletConf.set(original.copy(columnarExecution = true, defaultShufflePartitions = 4))
    val left = DistCollection(Seq((1, 10), (2, 20), (3, 30)), 2)
    val right = DistCollection(Seq((1, "a"), (2, "b"), (3, "c")), 2)
    ColumnarPlanner.lower(left.plan).isDefined shouldBe true
    ColumnarPlanner.lower(right.plan).isDefined shouldBe false
    val joinPlan = left.join(right).plan
    val cogroupPlan = left.cogroup(right).plan
    MixedJoin
      .partitions(joinPlan, QueryContext.of(ScarletConf.get, ScarletRuntime.get))
      .isDefined shouldBe true
    val query = QueryContext.of(
      ScarletConf.get.copy(defaultShufflePartitions = 7),
      ScarletRuntime.get,
    )
    val service = new DefaultExecutionService()
    val joined = service.executePartitions(joinPlan, query)
    joined.size shouldBe 7
    val grouped = service.executePartitions(cogroupPlan, query)
    grouped.size shouldBe 7
    service.executePartitions(joinPlan).size shouldBe 4
    service.executePartitions(cogroupPlan).size shouldBe 4
  }

  it should "honor an explicit broadcastJoinThreshold of zero" in {
    ScarletConf.set(
      original.copy(broadcastJoinThreshold = 1000L, enableSortMergeJoin = true),
    )
    val shuffle = ScarletRuntime.get.shuffle
    def store(rows: Seq[(String, Int)]) =
      shuffle.write(
        ShuffleService.ShuffleData(Map(PartitionId(0) -> rows)),
      )
    val leftId = store(Seq("a" -> 1, "b" -> 2))
    val rightId = store(Seq("a" -> 10, "b" -> 20))
    val wouldBroadcast = QueryContext.of(ScarletConf.get, ScarletRuntime.get)
    new JoinExecutor(wouldBroadcast).selectJoinStrategy(leftId, rightId) shouldBe
      Plan.JoinStrategy.Broadcast
    val forced = QueryContext.of(
      ScarletConf.get.copy(broadcastJoinThreshold = 0L),
      ScarletRuntime.get,
    )
    new JoinExecutor(forced).selectJoinStrategy(leftId, rightId) shouldBe
      Plan.JoinStrategy.SortMerge
    new JoinExecutor(wouldBroadcast).selectJoinStrategy(leftId, rightId) shouldBe
      Plan.JoinStrategy.Broadcast
  }

  private def shuffleWidth(graph: StageBuilder.StageGraph): Int =
    val widths = graph.stages.values.flatMap { info =>
      info.wideOp.collect { case DistinctWideOp(meta) => meta.numPartitions }
    }.toSet
    widths should have size 1
    widths.headOption.getOrElse(fail("expected a distinct shuffle width"))

  it should "submit row tasks with the context retry policy" in {
    val attempts = new AtomicInteger(0)
    def failingTask: RunnableTask[Int, Int] =
      new RunnableTask[Int, Int]:
        def run(): Partition[Int] =
          val _ = attempts.incrementAndGet()
          throw new IOException("row-retry")

    val runtime = ScarletRuntime.get
    val zero = QueryContext.of(
      ScarletConf.get.copy(maxTaskRetries = 0, baseRetryDelayMs = 1L, maxRetryDelayMs = 2L),
      runtime,
    )
    intercept[IOException] {
      zero.scheduler.submitWithRetry(Seq(failingTask), zero.retryPolicy)
    }
    attempts.get() shouldBe 1

    attempts.set(0)
    val two = QueryContext.of(
      ScarletConf.get.copy(maxTaskRetries = 2, baseRetryDelayMs = 1L, maxRetryDelayMs = 2L),
      runtime,
    )
    intercept[IOException] {
      two.scheduler.submitWithRetry(Seq(failingTask), two.retryPolicy)
    }
    attempts.get() shouldBe 3
  }

  it should "not retry a ClassCastException from a row task" in {
    val attempts = new AtomicInteger(0)
    val query = QueryContext.of(
      ScarletConf.get.copy(maxTaskRetries = 3, baseRetryDelayMs = 1L, maxRetryDelayMs = 2L),
      ScarletRuntime.get,
    )
    val task = new RunnableTask[Int, Int]:
      def run(): Partition[Int] =
        val _ = attempts.incrementAndGet()
        throw new ClassCastException("user")
    intercept[ClassCastException] {
      query.scheduler.submitWithRetry(Seq(task), query.retryPolicy)
    }
    attempts.get() shouldBe 1
  }
