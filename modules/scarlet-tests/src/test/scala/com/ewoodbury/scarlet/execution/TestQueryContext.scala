package com.ewoodbury.scarlet.execution

import java.io.IOException
import java.nio.file.Files
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}
import java.util.logging.{Handler, Level, LogRecord, Logger}

import scala.jdk.CollectionConverters.*

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.TestDatasetSupport
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, Partition, PartitionId, Plan, WideInput}
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.runtime.api.{RunnableTask, ShuffleService}
import com.ewoodbury.scarlet.runtime.local.LocalBroadcastService

/**
 * Guards QueryContext plumbing. These assertions fail if an explicit context is ignored and the
 * code still reads only the process globals, or if the compatibility default snapshots conf or
 * runtime instead of reading them live.
 */
class TestQueryContext
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach
    with ConfLifecycle:

  private val original = originalConf

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    EngineConfig.set(original)

  "QueryContext.compatibility" should "read EngineConfig live, not as a snapshot" in {
    val query = QueryContext.compatibility
    val first = query.conf.defaultPartitions
    EngineConfig.set(original.copy(defaultPartitions = first + 3))
    query.conf.defaultPartitions shouldBe first + 3
  }

  "QueryContext.firstFailure" should "ignore duplicate throwable references without self-suppression" in {
    val shared = new RuntimeException("shared-singleton")
    val found = QueryContext.firstFailure(
      () => throw shared,
      () => throw shared,
    )
    found shouldBe Some(shared)
    shared.getSuppressed.isEmpty shouldBe true
  }

  "QueryContext.run" should "release MemoryPool accounting cleanly on OutOfMemoryError" in {
    val query = QueryContext.compatibility
    val oom = new OutOfMemoryError("simulated heap exhaustion")
    val beforeUsed = MemoryPool.shared.usedBytes
    val beforeRunning = MemoryPool.shared.running
    val thrown = intercept[OutOfMemoryError] {
      QueryContext.run[Unit](query) { ctx =>
        val _ = ctx.memory.reserve(MemoryPool.Step)
        throw oom
      }
    }
    thrown shouldBe theSameInstanceAs(oom)
    MemoryPool.shared.usedBytes shouldBe beforeUsed
    MemoryPool.shared.running shouldBe beforeRunning
  }

  it should "rethrow the original error unchanged when release throws the same instance" in {
    val query = QueryContext.compatibility
    val oom = new OutOfMemoryError("simulated heap exhaustion")
    val beforeUsed = MemoryPool.shared.usedBytes
    val beforeRunning = MemoryPool.shared.running
    val thrown = intercept[OutOfMemoryError] {
      QueryContext.run[Unit](query) { ctx =>
        query.releaseFailure.set(Some(oom))
        val _ = ctx.memory.reserve(MemoryPool.Step)
        throw oom
      }
    }
    thrown shouldBe theSameInstanceAs(oom)
    thrown.getSuppressed.isEmpty shouldBe true
    MemoryPool.shared.usedBytes shouldBe beforeUsed
    MemoryPool.shared.running shouldBe beforeRunning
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

  "Executor" should "spill a hash join from the query conf when the process global is off" in {
    val dir = Files.createTempDirectory("scarlet-wide-spill")
    EngineConfig.set(
      original.copy(
        columnarExecution = true,
        spillEnabled = false,
        spillBudgetBytes = 1L,
        spillDirectory = dir.toString,
        defaultPartitions = 2,
      ),
    )
    val left = DatasetPlans.ofColumns(
      Vector(WideInput.ints("k", Array(1, 2)), WideInput.longs("v", Array(10L, 20L))),
      1,
    )
    val right = DatasetPlans.ofColumns(
      Vector(WideInput.ints("k", Array(2, 3)), WideInput.longs("p", Array(7L, 8L))),
      1,
    )
    val op = PhysicalPlanner.lower(left.hashJoinColumns(right, 0, 0).plan).getOrElse {
      fail("expected the hash join to lower")
    }
    WideExchange.resetForTest()
    try
      val quiet = QueryContext.of(EngineConfig.get, ScarletRuntime.get)
      val _ = Executor.partitions(op, quiet)
      WideExchange.filesWrittenForTest shouldBe 0L
      WideExchange.resetForTest()
      val query = QueryContext.of(EngineConfig.get.copy(spillEnabled = true), ScarletRuntime.get)
      val _ = Executor.partitions(op, query)
      WideExchange.filesWrittenForTest should be > 0L
    finally
      WideExchange.resetForTest()
      EngineConfig.set(original)
      SpillStore.listForTest(dir).foreach { path =>
        val _ = Files.deleteIfExists(path)
      }
      val _ = Files.deleteIfExists(dir)
  }

  "PhysicalPlanner.lower" should "honor an explicit context's columnarExecution flag" in {
    EngineConfig.set(original.copy(columnarExecution = true))
    val plan = DatasetPlans.fromIterable(Seq(1, 2, 3), 1).map(_ + 1).plan
    PhysicalPlanner.lower(plan).isDefined shouldBe true
    val query = QueryContext.of(original.copy(columnarExecution = false), ScarletRuntime.get)
    PhysicalPlanner.lower(plan, query) shouldBe Option.empty[PhysicalOp]
    TypedActs.tryRun(plan, query) shouldBe Option.empty[Seq[Partition[Int]]]
    // The process-global flag is still on, so the no-context overload is unchanged.
    PhysicalPlanner.lower(plan).isDefined shouldBe true
  }

  "StageBuilder" should "use defaultPartitions from the explicit context" in {
    EngineConfig.set(original.copy(columnarExecution = false, defaultPartitions = 4))
    val plan = DatasetPlans.fromIterable(Seq(1, 2, 2, 3, 1), 2).distinct().plan
    val query = QueryContext.of(
      EngineConfig.get.copy(defaultPartitions = 7),
      ScarletRuntime.get,
    )
    shuffleWidth(StageBuilder.buildStageGraph(plan, query)) shouldBe 7
    shuffleWidth(StageBuilder.buildStageGraph(plan)) shouldBe 4
  }

  "DefaultExecutionService" should "execute a row distinct at the context shuffle width" in {
    EngineConfig.set(original.copy(columnarExecution = false, defaultPartitions = 4))
    val plan = DatasetPlans.fromIterable(Seq(1, 2, 2, 3, 1, 4), 2).distinct().plan
    val service = new DefaultExecutionService()
    service.executePartitions(plan).size shouldBe 4
    val query = QueryContext.of(
      EngineConfig.get.copy(defaultPartitions = 7),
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
    val numbers = DatasetPlans.fromIterable(Seq(1, 2, 3), 1)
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
    EngineConfig.set(original.copy(columnarExecution = true, defaultPartitions = 4))
    val plan = DatasetPlans.fromIterable(Seq(1, 2, 2, 3, 1, 4), 2).distinct().plan
    val service = new DefaultExecutionService()
    service.executePartitions(plan).size shouldBe 4
    val query = QueryContext.of(
      EngineConfig.get.copy(defaultPartitions = 7),
      ScarletRuntime.get,
    )
    val parts = service.executePartitions(plan, query)
    parts.size shouldBe 7
    parts.flatMap(_.data).toSet shouldBe Set(1, 2, 3, 4)
    service.executePartitions(plan).size shouldBe 4
  }

  it should "use the context shuffle width for a mixed join and cogroup" in {
    EngineConfig.set(original.copy(columnarExecution = true, defaultPartitions = 4))
    val left = DatasetPlans.fromIterable(Seq((1, 10), (2, 20), (3, 30)), 2)
    val right = DatasetPlans.fromIterable(Seq((1, "a"), (2, "b"), (3, "c")), 2)
    PhysicalPlanner.lower(left.plan).isDefined shouldBe true
    PhysicalPlanner.lower(right.plan).isDefined shouldBe false
    val joinPlan = left.join(right).plan
    val cogroupPlan = TestDatasetSupport.cogroup(left, right).plan
    RowBoundary
      .joinOneSide(joinPlan, QueryContext.of(EngineConfig.get, ScarletRuntime.get))
      .isDefined shouldBe true
    val query = QueryContext.of(
      EngineConfig.get.copy(defaultPartitions = 7),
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
    EngineConfig.set(
      original.copy(broadcastJoinThreshold = 1000L, enableSortMergeJoin = true),
    )
    val shuffle = ScarletRuntime.get.shuffle
    def store(rows: Seq[(String, Int)]) =
      shuffle.write(
        ShuffleService.ShuffleData(Map(PartitionId(0) -> rows)),
      )
    val leftId = store(Seq("a" -> 1, "b" -> 2))
    val rightId = store(Seq("a" -> 10, "b" -> 20))
    val wouldBroadcast = QueryContext.of(EngineConfig.get, ScarletRuntime.get)
    new JoinExecutor(wouldBroadcast).selectJoinStrategy(leftId, rightId) shouldBe
      Plan.JoinStrategy.Broadcast
    val forced = QueryContext.of(
      EngineConfig.get.copy(broadcastJoinThreshold = 0L),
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
      EngineConfig.get.copy(maxTaskRetries = 0, baseRetryDelayMs = 1L, maxRetryDelayMs = 2L),
      runtime,
    )
    intercept[IOException] {
      zero.scheduler.submitWithRetry(Seq(failingTask), zero.retryPolicy)
    }
    attempts.get() shouldBe 1

    attempts.set(0)
    val two = QueryContext.of(
      EngineConfig.get.copy(maxTaskRetries = 2, baseRetryDelayMs = 1L, maxRetryDelayMs = 2L),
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
      EngineConfig.get.copy(maxTaskRetries = 3, baseRetryDelayMs = 1L, maxRetryDelayMs = 2L),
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

  "PhysicalPlanner.lower" should "use JoinCost's broadcast threshold from the query conf" in {
    EngineConfig.set(
      original.copy(
        columnarExecution = true,
        enableSortMergeJoin = false,
        broadcastJoinThreshold = 0L,
      ),
    )
    val left = DatasetPlans.ofIntPairs(Array(1, 2), Array(10, 20), 2)
    val right = DatasetPlans.ofIntPairs(Array(1, 3), Array(100, 30), 1)
    val plan = left.join(right).plan
    PhysicalPlanner.lower(plan).map(_.shape) shouldBe Some(
      "HashJoin(Exchange(Scan), Exchange(Scan))",
    )
    val query = QueryContext.of(
      EngineConfig.get.copy(broadcastJoinThreshold = 1000L),
      ScarletRuntime.get,
    )
    PhysicalPlanner.lower(plan, query).map(_.shape) shouldBe Some("BroadcastJoin(Scan, Scan)")
    PhysicalPlanner.lower(plan).map(_.shape) shouldBe Some(
      "HashJoin(Exchange(Scan), Exchange(Scan))",
    )
  }

  it should "gate LoweringTrace on the query conf, not the process flag" in {
    val refused = DatasetPlans
      .fromIterable(Seq(1 -> 2, 3 -> 4), 1)
      .reduceByKey[Int, Int](_ + _)
      .sortByIntKey
      .plan
    val sortLine = "lowering refused node=SortByIntKeyOp kind=Pairs lowering=SortLowering"
    EngineConfig.set(original.copy(columnarExecution = true, traceLowering = false))
    val tracing = QueryContext.of(EngineConfig.get.copy(traceLowering = true), ScarletRuntime.get)
    val quiet = QueryContext.of(EngineConfig.get, ScarletRuntime.get)
    traceLines {
      val _ = PhysicalPlanner.lower(refused, tracing)
    } shouldBe Vector(sortLine)
    traceLines {
      val _ = PhysicalPlanner.lower(refused, quiet)
      val _ = PhysicalPlanner.lower(refused)
    } shouldBe Vector.empty[String]
    EngineConfig.set(original.copy(columnarExecution = true, traceLowering = true))
    traceLines {
      val _ = PhysicalPlanner.lower(refused, quiet)
    } shouldBe Vector.empty[String]
    traceLines {
      val _ = PhysicalPlanner.lower(refused)
    } shouldBe Vector(sortLine)
  }

  it should "honor the query broadcast build budget" in {
    val left = DatasetPlans.ofIntPairs(Array(1, 2), Array(10, 20), 2)
    val right = DatasetPlans.ofIntPairs(Array(1, 1, 3), Array(100, 101, 30), 1)
    val plan = left.broadcastJoin(right).plan
    val rows = 3
    val estimate = HashJoin.retainedBuildBytes(rows)
    EngineConfig.set(
      original.copy(columnarExecution = true, broadcastBuildBudgetBytes = estimate - 1),
    )
    intercept[IllegalStateException] {
      TypedActs.tryRun(plan)
    }.getMessage should include("above the budget")
    val query = QueryContext.of(
      EngineConfig.get.copy(broadcastBuildBudgetBytes = estimate + 1024L),
      ScarletRuntime.get,
    )
    TypedActs.tryRun(plan, query).isDefined shouldBe true
  }

  "SelectedSort" should "spill from the query conf when the process global is off" in {
    val dir = Files.createTempDirectory("scarlet-sort-spill")
    EngineConfig.set(
      original.copy(
        columnarExecution = true,
        spillEnabled = false,
        spillBudgetBytes = 1L,
        spillDirectory = dir.toString,
      ),
    )
    val plan = DatasetPlans
      .ofIntPairs(Array(4, 1, 3, 1, 2, 0, 5, 2), Array(1, 2, 3, 4, 5, 6, 7, 8), 2)
      .sortByIntKey
      .plan
    RankSplitRuns.resetForTest()
    try
      val quiet = QueryContext.of(EngineConfig.get, ScarletRuntime.get)
      val _ = TypedActs.tryRun(plan, quiet)
      RankSplitRuns.filesWrittenForTest shouldBe 0L
      RankSplitRuns.resetForTest()
      val query = QueryContext.of(EngineConfig.get.copy(spillEnabled = true), ScarletRuntime.get)
      val rows =
        TypedActs.tryRun(plan, query).getOrElse(fail("sort should run")).flatMap(_.data)
      rows.map(_._1) shouldBe Seq(0, 1, 1, 2, 2, 3, 4, 5)
      RankSplitRuns.filesWrittenForTest should be > 0L
    finally
      RankSplitRuns.resetForTest()
      EngineConfig.set(original)
      SpillStore.listForTest(dir).foreach { path =>
        val _ = Files.deleteIfExists(path)
      }
      val _ = Files.deleteIfExists(dir)
  }

  "QueryContext.of" should "keep a dedicated metrics sink that a later process install does not replace" in {
    val query = QueryContext.of(EngineConfig.get, ScarletRuntime.get)
    query.metrics shouldBe a[CountingSink]
    query.metrics should not be theSameInstanceAs(ColumnMetrics.sink)
    val installed = new CountingSink
    val previous = ColumnMetrics.install(installed)
    try query.metrics should not be theSameInstanceAs(installed)
    finally ColumnMetrics.restore(previous)
  }

  it should "record tryRun notes on the query sink, not a process sink" in {
    val process = new CountingSink
    ColumnMetrics.withSink(process) {
      val query = QueryContext.of(original.copy(columnarExecution = true), ScarletRuntime.get)
      val plan = DatasetPlans.fromIterable(Seq(1, 2, 3, 4), 2).map(_ + 1).plan
      val rows = TypedActs
        .tryRun(plan, query)
        .getOrElse(fail("map should lower"))
        .flatMap(_.data)
      rows should contain theSameElementsAs Seq(2, 3, 4, 5)
      counted(query) should be > 0L
      process.batchCount shouldBe 0L
      process.primitiveEncodeCount shouldBe 0L
      process.decodedValueCount shouldBe 0L
    }
  }

  it should "keep concurrent query sinks isolated" in {
    EngineConfig.set(original.copy(columnarExecution = true))
    val small = DatasetPlans.fromIterable(Seq(1, 2, 3), 1).map(_ + 1).plan
    val large = DatasetPlans.fromIterable(1 to 256, 4).map(_ + 1).plan
    val first = QueryContext.of(EngineConfig.get, ScarletRuntime.get)
    val second = QueryContext.of(EngineConfig.get, ScarletRuntime.get)
    val failed = new AtomicReference[Option[Throwable]](None)
    @scala.annotation.nowarn("id=E235") // Captures AssertionError/Throwable from worker thread.
    def runJob(plan: Plan[Int], query: QueryContext, check: Seq[Int] => Unit): Unit =
      try
        val rows = TypedActs.tryRun(plan, query).getOrElse(fail("map should lower"))
        check(rows.flatMap(_.data))
      catch
        case thrown: Throwable =>
          val _ = failed.compareAndSet(None, Some(thrown))

    val left = new Thread(() =>
      runJob(small, first, rows => rows should contain theSameElementsAs Seq(2, 3, 4)),
    )
    val right = new Thread(() => runJob(large, second, rows => rows.size shouldBe 256))
    left.start()
    right.start()
    left.join()
    right.join()
    failed.get() match
      case Some(thrown) => throw thrown
      case None => ()
    val smallCount = counted(first)
    val largeCount = counted(second)
    smallCount should be > 0L
    largeCount should be > smallCount
  }

  private def counted(query: QueryContext): Long =
    query.metrics match
      case sink: CountingSink =>
        sink.batchCount + sink.visitCount + sink.decodedValueCount + sink.primitiveEncodeCount +
          sink.fusedCount
      case _ => fail("expected a counting sink")

  /** The trace lines logged on the `LoweringTrace` logger while `body` runs, in record order. */
  private def traceLines(body: => Unit): Vector[String] =
    val logger = Logger.getLogger("com.ewoodbury.scarlet.execution.LoweringTrace")
    val records = new CopyOnWriteArrayList[LogRecord]
    val handler = new Handler:
      override def publish(record: LogRecord): Unit =
        val _ = records.add(record)
      override def flush(): Unit = ()
      override def close(): Unit = ()
    handler.setLevel(Level.ALL)
    logger.addHandler(handler)
    try
      body
      records.iterator.asScala.toVector.map(_.getMessage)
    finally
      logger.removeHandler(handler)
      handler.close()
