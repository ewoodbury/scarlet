package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Path}
import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}
import java.util.concurrent.locks.LockSupport
import java.util.concurrent.{
  Callable,
  CancellationException,
  Executors,
  TimeUnit,
  TimeoutException,
}

import scala.concurrent.duration.{FiniteDuration, MILLISECONDS, NANOSECONDS}

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.columnar.internal.{ColumnMetrics, CountingSink, SpillStore}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*
import com.ewoodbury.scarlet.runtime.api.RunnableTask
import com.ewoodbury.scarlet.runtime.{ScarletRuntime, TaskExecutionWrapper}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Pins the per-query options of [[QueryOptions]]: defaults keep today's behavior, a memory limit
 * fails a query with [[MemoryLimitExceededException]], per-query spill caps trip and clean up,
 * cancellation and timeout fail at checkpoints without retry, workers inherit the bound options,
 * and concurrent queries with different options stay independent of each other and of the process
 * conf. Each spill test uses a dedicated temp directory and turns spill on only inside the test.
 */
class TestQueryOptions extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private val originalConf = EngineConfig.get

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  override def afterEach(): Unit =
    EngineConfig.set(originalConf)
    ()

  "QueryOptions defaults" should "be no limit, no caps, no timeout, and no token" in {
    val options = QueryOptions.default
    options.memoryLimitBytes.isEmpty shouldBe true
    QueryOptionsAccess.spillMaxFiles(options).isEmpty shouldBe true
    QueryOptionsAccess.spillMaxBytes(options).isEmpty shouldBe true
    options.timeout.isEmpty shouldBe true
    options.cancellation.isEmpty shouldBe true
    QueryOptions() shouldBe options
  }

  it should "read as the default when no options are bound" in {
    QueryOptions.current should be theSameInstanceAs QueryOptions.default
  }

  it should "bind per thread, nest, and restore on exit" in {
    val outer = QueryOptions(memoryLimitBytes = Some(1024L))
    val inner = QueryOptions(memoryLimitBytes = Some(2048L))
    QueryOptions.using(outer) {
      QueryOptions.current should be theSameInstanceAs outer
      QueryOptions.using(inner) {
        QueryOptions.current should be theSameInstanceAs inner
      }
      QueryOptions.current should be theSameInstanceAs outer
    }
    QueryOptions.current should be theSameInstanceAs QueryOptions.default
  }

  it should "restore the previous binding when the body throws" in {
    val outer = QueryOptions(memoryLimitBytes = Some(1024L))
    intercept[IllegalArgumentException] {
      QueryOptions.using[Unit](outer) {
        QueryOptions.using[Unit](QueryOptions.default) {
          throw new IllegalArgumentException("body failed")
        }
      }
    }
    QueryOptions.current should be theSameInstanceAs QueryOptions.default
  }

  it should "reject non-positive limits, caps, and timeouts" in {
    an[IllegalArgumentException] should be thrownBy QueryOptions(memoryLimitBytes = Some(0L))
    an[IllegalArgumentException] should be thrownBy QueryOptions(memoryLimitBytes = Some(-1L))
    an[IllegalArgumentException] should be thrownBy QueryOptionsAccess.withSpill(spillMaxFiles =
      Some(0),
    )
    an[IllegalArgumentException] should be thrownBy QueryOptionsAccess.withSpill(spillMaxBytes =
      Some(0L),
    )
    an[IllegalArgumentException] should be thrownBy
      QueryOptions(timeout = Some(FiniteDuration(0L, MILLISECONDS)))
  }

  "a collect with default options" should "return the same rows as a plain collect" in {
    val planned = numbers.groupColumns(0, 1)
    cellsOf(planned.collect()) shouldBe cellsOf(planned.collect(QueryOptions()))
  }

  it should "count the same as a plain count" in {
    val planned = numbers.groupColumns(0, 1)
    planned.count() shouldBe planned.count(QueryOptions())
  }

  "a query cancelled before it starts" should "fail with CancellationException and do no work" in {
    val token = CancellationToken()
    token.cancel()
    val ran = AtomicInteger(0)
    val planned = DatasetPlans.fromIterable(Seq(1, 2, 3), 2).map { value =>
      val _ = ran.incrementAndGet()
      value
    }
    val thrown = intercept[CancellationException] {
      planned.collect(QueryOptions(cancellation = Some(token)))
    }
    thrown.getMessage should include("cancelled")
    ran.get() shouldBe 0
  }

  "a query cancelled from a user function" should "fail and return no result" in {
    val token = CancellationToken()
    val planned = DatasetPlans.fromIterable(Seq(1, 2, 3, 4, 5, 6, 7, 8), 2).map { value =>
      if value == 1 then token.cancel()
      value
    }
    intercept[CancellationException] {
      planned.collect(QueryOptions(cancellation = Some(token)))
    }
    token.isCancelled shouldBe true
  }

  it should "stop at the next row when the function takes whole rows" in {
    type Pair = (Int, List[Int])
    def rows: Dataset[Pair] =
      DatasetPlans.fromIterable((1 to 10000).map(row => (row, List(row))), 1)
    val shapes = List[(String, (Pair => Pair) => Dataset[Pair])](
      "map" -> (f => rows.map(f)),
      "filter" -> (f => rows.filter(row => f(row)._1 > 0)),
      "flatMap" -> (f => rows.flatMap(row => List(f(row)))),
      "mapPartitions" -> (f => rows.mapPartitions(_.map(f))),
    )
    shapes.foreach { case (name, shape) =>
      val token = CancellationToken()
      val calls = AtomicInteger(0)
      val planned = shape { row =>
        if calls.incrementAndGet() == 10 then token.cancel()
        row
      }
      withClue(name) {
        intercept[CancellationException] {
          planned.collect(QueryOptions(cancellation = Some(token)))
        }
        calls.get() shouldBe 10
      }
    }
  }

  "a query whose timeout elapses" should "fail with TimeoutException and release its job" in {
    withTempDir { dir =>
      withConf(dir, columnar = false) {
        val token = CancellationToken()
        val options = QueryOptions(
          timeout = Some(FiniteDuration(100L, MILLISECONDS)),
          cancellation = Some(token),
        )
        val planned = numbers.groupColumns(0, 1).mapPartitions { rows =>
          // The oracle is the token firing, not the clock: the wait ends when the watchdog
          // fires, and the bounded deadline only guards against a stuck watchdog.
          val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5L)
          while (!token.isCancelled && System.nanoTime() < deadline)
            LockSupport.parkNanos(1_000_000L)
          rows
        }
        val thrown = intercept[TimeoutException] {
          planned.collect(options)
        }
        thrown.getMessage should include("timed out")
        token.firedCause.isDefined shouldBe true
        token.firedCause.exists(_.isInstanceOf[TimeoutException]) shouldBe true
        // The group spilled while the query ran; the failed job left no file behind.
        ColumnMetrics.spillFileCount should be > 0L
        SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
      }
    }
  }

  it should "fail also when it ends before the watchdog's thread wakes" in {
    // Each of these does nothing, so most would be over before another thread can stop them.
    val options = QueryOptions(timeout = Some(FiniteDuration(1L, NANOSECONDS)))
    (1 to 500).foreach { _ =>
      val query = QueryContext.of(EngineConfig.get, ScarletRuntime.get, options)
      intercept[TimeoutException](QueryContext.run(query)(_ => 1))
    }
  }

  "a per-query spill file cap" should "trip while the process cap stays at its default" in {
    withTempDir { dir =>
      withConf(dir, columnar = false) {
        EngineConfig.get.spillMaxFiles shouldBe SpillStore.DefaultMaxFiles
        val thrown = intercept[Throwable] {
          numbers.groupColumns(0, 1).collect(QueryOptionsAccess.withSpill(spillMaxFiles = Some(1)))
        }
        chainMessages(thrown) should include("maxFiles cap is 1")
        SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
        EngineConfig.get.spillMaxFiles shouldBe SpillStore.DefaultMaxFiles
      }
    }
  }

  it should "trip the per-query spill byte cap the same way" in {
    withTempDir { dir =>
      withConf(dir, columnar = false) {
        val thrown = intercept[Throwable] {
          numbers
            .groupColumns(0, 1)
            .collect(QueryOptionsAccess.withSpill(spillMaxBytes = Some(8L)))
        }
        chainMessages(thrown) should include("maxBytes cap is 8")
        SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
      }
    }
  }

  "a query over its memory limit" should "fail with the documented exception" in {
    val options = QueryOptions(memoryLimitBytes = Some(1L))
    val thrown = intercept[MemoryLimitExceededException] {
      numbers.groupColumns(0, 1).collect(options)
    }
    thrown.limitBytes shouldBe 1L
    thrown.observedBytes should be > 1L
    thrown shouldBe a[NonRetryable]
    thrown.getMessage should include("limit is 1 bytes")
    thrown.getMessage should include(thrown.observedBytes.toString)
  }

  "a cancelled task" should "fail at its checkpoint without running or retrying" in {
    val token = CancellationToken()
    token.cancel()
    val wrapper = TaskExecutionWrapper.withRetryPolicy(
      RetryPolicy.ExponentialBackoff(
        maxRetries = 3,
        baseDelay = FiniteDuration(1L, MILLISECONDS),
        maxDelay = FiniteDuration(2L, MILLISECONDS),
      ),
    )
    val ran = AtomicInteger(0)
    val task = new RunnableTask[Int, Int]:
      def run(): Partition[Int] =
        val _ = ran.incrementAndGet()
        Partition(Seq(1))
    val _ = QueryOptions.using(QueryOptions(cancellation = Some(token))) {
      val thrown = intercept[CancellationException] {
        wrapper.executeWithRetry(task, "cancelled-task")
      }
      thrown.getMessage should include("cancelled")
    }
    ran.get() shouldBe 0
  }

  "a task that fails with CancellationException" should "not be retried" in {
    val wrapper = TaskExecutionWrapper.withRetryPolicy(
      RetryPolicy.ExponentialBackoff(
        maxRetries = 3,
        baseDelay = FiniteDuration(1L, MILLISECONDS),
        maxDelay = FiniteDuration(2L, MILLISECONDS),
      ),
    )
    val ran = AtomicInteger(0)
    val task = new RunnableTask[Int, Int]:
      def run(): Partition[Int] =
        val _ = ran.incrementAndGet()
        throw new CancellationException("task cancelled mid-flight")
    intercept[CancellationException] {
      wrapper.executeWithRetry(task, "cancelling-task")
    }
    ran.get() shouldBe 1
  }

  "a task that fails with a query timeout" should "not be retried" in {
    val token = CancellationToken()
    val _ = token.fireTimeout(FiniteDuration(10L, MILLISECONDS))
    val wrapper = TaskExecutionWrapper.withRetryPolicy(
      RetryPolicy.ExponentialBackoff(
        maxRetries = 3,
        baseDelay = FiniteDuration(500L, MILLISECONDS),
        maxDelay = FiniteDuration(1000L, MILLISECONDS),
      ),
    )
    val ran = AtomicInteger(0)
    val task = new RunnableTask[Int, Int]:
      def run(): Partition[Int] =
        val _ = ran.incrementAndGet()
        token.throwIfCancelled()
        Partition(Seq(1))
    val thrown = intercept[TimeoutException] {
      wrapper.executeWithRetry(task, "timed-out-task")
    }
    thrown shouldBe a[NonRetryable]
    RetryPolicy.isPermanent(thrown) shouldBe true
    ran.get() shouldBe 1
  }

  "a timeout-only QueryOptions" should "bind an internal token for checkpoints" in {
    val observed = AtomicReference[Option[CancellationToken]](None)
    val planned = DatasetPlans.fromIterable(Seq(1, 2, 3, 4), 2).mapPartitions { rows =>
      val active = QueryOptions.current.cancellation
      val _ = observed.compareAndSet(None, active)
      val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5L)
      while (!active.exists(_.isCancelled) && System.nanoTime() < deadline)
        LockSupport.parkNanos(1_000_000L)
      CancellationToken.checkCurrent()
      rows
    }
    val thrown = intercept[TimeoutException] {
      planned.collect(QueryOptions(timeout = Some(FiniteDuration(50L, MILLISECONDS))))
    }
    thrown shouldBe a[NonRetryable]
    observed.get().isDefined shouldBe true
    observed.get().exists(_.isCancelled) shouldBe true
  }

  "a pool worker" should "see the options bound on the submitting thread" in {
    val token = CancellationToken()
    val observed = AtomicReference[Option[CancellationToken]](None)
    val planned = DatasetPlans.fromIterable(Seq(1, 2, 3, 4), 2).map { value =>
      val _ = observed.compareAndSet(None, QueryOptions.current.cancellation)
      value
    }
    val _ = planned.collect(QueryOptions(cancellation = Some(token)))
    observed.get() shouldBe Some(token)
  }

  "the worker snapshot" should "carry the bound options to the worker body and restore after" in {
    val token = CancellationToken()
    val options = QueryOptions(cancellation = Some(token), memoryLimitBytes = Some(4096L))
    val captured = QueryOptions.using(options)(WorkerLocals.snapshot())
    val observed = AtomicReference[QueryOptions](QueryOptions.default)
    QueryOptions.using[Unit](QueryOptions.default) {
      WorkerLocals.using(captured) {
        observed.set(QueryOptions.current)
      }
    }
    observed.get() should be theSameInstanceAs options
    QueryOptions.current should be theSameInstanceAs QueryOptions.default
  }

  "concurrent queries with different options" should "stay independent of each other and of the conf" in {
    val confBefore = EngineConfig.get
    val token = CancellationToken()
    token.cancel()
    val outcomeA = AtomicReference[String]("none")
    val outcomeB = AtomicReference[String]("none")
    val pool = Executors.newFixedThreadPool(2)
    try
      val jobA: Callable[Unit] = () =>
        outcomeA.set(
          try
            val _ = numbers.groupColumns(0, 1).collect(QueryOptions(cancellation = Some(token)))
            "no-throw"
          catch case _: CancellationException => "cancelled",
        )
      val jobB: Callable[Unit] = () =>
        val rows = numbers.groupColumns(0, 1).collect()
        outcomeB.set(s"rows:${cellsOf(rows).size}")
      val futureA = pool.submit(jobA)
      val futureB = pool.submit(jobB)
      val _ = futureA.get(30L, TimeUnit.SECONDS)
      val _ = futureB.get(30L, TimeUnit.SECONDS)
      outcomeA.get() shouldBe "cancelled"
      outcomeB.get() should startWith("rows:")
      EngineConfig.get shouldBe confBefore
    finally
      pool.shutdown()
      ()
  }

  "Sql.run with options" should "match the plain run for defaults and honor a fired token" in {
    val sales = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2, 3)),
        WideInput.ints("amount", Array(10, 20, 30)),
      ),
      2,
    )
    val tables = Map("sales" -> sales)
    val plain = Sql.run("select count(*) from sales", tables)
    val withDefault = Sql.run("select count(*) from sales", tables, Seq.empty, QueryOptions())
    (plain, withDefault) match
      case (QueryResult.Value(Some(value), _), QueryResult.Value(Some(other), _)) =>
        value shouldBe other
        value shouldBe 3L
      case other => fail(s"expected scalar results, got $other")
    val token = CancellationToken()
    token.cancel()
    intercept[CancellationException] {
      Sql.run(
        "select count(*) from sales",
        tables,
        Seq.empty,
        QueryOptions(cancellation = Some(token)),
      )
    }
  }

  private def numbers: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts(
          "k",
          Array(1, 1, 0, 2, 2, 3, -1, 2),
          Array(true, true, false, true, true, true, true, true),
        ),
        WideInput.ints("q", Array(10, 0, 7, 4, 8, 1, 9, 5)),
      ),
      4,
    )

  private def cellsOf(rows: Iterable[Row]): Vector[Vector[Cell]] =
    rows.map(_.cells).toVector

  private def withTempDir(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-query-options")
    try body(dir)
    finally
      SpillStore.listForTest(dir).foreach(path => Files.deleteIfExists(path))
      Files.deleteIfExists(dir)

  private def withConf(
      dir: Path,
      columnar: Boolean,
  )(body: => Unit): Unit =
    EngineConfig.set(
      originalConf.copy(
        columnarExecution = columnar,
        columnarBatchSize = 1024,
        threadPoolSize = 2,
        defaultPartitions = 4,
        spillEnabled = true,
        spillBudgetBytes = 64L,
        spillDirectory = dir.toString,
        spillMaxFiles = SpillStore.DefaultMaxFiles,
        spillMaxBytes = SpillStore.DefaultMaxBytes,
        spillFanIn = 8,
      ),
    )
    try ColumnMetrics.withSink(new CountingSink) { body }
    finally
      EngineConfig.set(originalConf)
      SpillStore.listForTest(dir).foreach(path => Files.deleteIfExists(path))
      Files.deleteIfExists(dir)

  /** Messages of the whole cause chain, so a wrapped cap failure still matches. */
  private def chainMessages(thrown: Throwable): String =
    val own = Option(thrown.getMessage).getOrElse("")
    Option(thrown.getCause) match
      case Some(cause) => own + "\n" + chainMessages(cause)
      case None => own
