package com.ewoodbury.scarlet.api

import java.nio.file.{Files, Path}
import java.util.concurrent.atomic.AtomicReference
import java.util.concurrent.{CountDownLatch, Executors, TimeUnit}

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.api.internal.{DatasetPlans, ScarletEngineAccess}
import com.ewoodbury.scarlet.columnar.internal.{GroupByKeySpill, SpillStore}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput, WorkerLocals}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * The engine lifecycle from inside `com.ewoodbury.scarlet`: an engine action runs under the
 * engine's conf and runtime on the calling thread and restores the process state, the worker
 * snapshot carries the engine conf to pool workers, two engines with different confs run
 * concurrently without touching the process globals, close is idempotent, refuses later actions,
 * and leaves a borrowed pool running, and the SQL entry points run under an engine.
 */
class TestScarletEngine extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private val original = EngineConfig.get
  private val base = original.copy(
    columnarExecution = true,
    columnarBatchSize = 64,
    threadPoolSize = 2,
    defaultPartitions = 2,
    spillEnabled = false,
  )

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    EngineConfig.set(base)

  override def afterEach(): Unit =
    EngineConfig.set(original)
    ()

  "an engine action" should "run under the engine conf and restore the process conf" in {
    val engineConf = base.copy(threadPoolSize = 1, columnarBatchSize = 8)
    val engine = ScarletEngineAccess(engineConf)
    try
      engine.isClosed shouldBe false
      engine.scoped(EngineConfig.get) shouldBe engineConf
      engine.collect(DatasetPlans.fromIterable(Seq(1, 2, 3, 4), 2)).toSeq.sorted shouldBe Seq(
        1,
        2,
        3,
        4,
      )
      EngineConfig.get shouldBe base
    finally engine.close()
  }

  it should "restore a previous thread override when it ends" in {
    val outerConf = base.copy(threadPoolSize = 3)
    val innerConf = base.copy(columnarBatchSize = 5)
    val engine = ScarletEngineAccess(innerConf)
    try
      EngineConfig.withOverride(outerConf) {
        engine.scoped { EngineConfig.get shouldBe innerConf }
        EngineConfig.get shouldBe outerConf
      }
      EngineConfig.get shouldBe base
    finally engine.close()
  }

  "the worker snapshot" should "carry the engine conf to another thread" in {
    val engineConf = base.copy(columnarBatchSize = 7)
    val _ = ScarletRuntime.get
    val seen = new AtomicReference[Option[EngineConfig]](None)
    val done = new CountDownLatch(1)
    EngineConfig.withOverride(engineConf) {
      val captured = WorkerLocals.snapshot()
      val worker = new Thread(() =>
        WorkerLocals.using(captured) {
          seen.set(Some(EngineConfig.get))
          done.countDown()
        },
      )
      worker.start()
      done.await(30L, TimeUnit.SECONDS) shouldBe true
    }
    seen.get() shouldBe Some(engineConf)
    EngineConfig.get shouldBe base
  }

  "an engine spill" should "write under the engine's directory and leave the process conf alone" in {
    val dir = Files.createTempDirectory("scarlet-engine-spill")
    val engine = ScarletEngineAccess(
      base.copy(
        spillEnabled = true,
        // The proven group-spill shape: a batch of at most four rows estimates at the budget,
        // and the nine-row bucket estimates above it, so the exchange bucket spills in runs.
        spillBudgetBytes = GroupByKeySpill.inputRowBytes(4L),
        spillDirectory = dir.toString,
        columnarBatchSize = 4,
        defaultPartitions = 1,
      ),
    )
    GroupByKeySpill.resetForTest()
    try
      val keys = Array.tabulate(9)(identity)
      val values = Array.tabulate(9)(key => key * 2)
      val grouped = DatasetPlans.ofIntPairs(keys, values, 1).groupByKey
      val rows = engine.collect(grouped).toSeq.map { (key, values) =>
        key -> values.toSeq
      }
      rows.toMap shouldBe (0 until 9).map(key => key -> Seq(key * 2)).toMap
      GroupByKeySpill.filesWrittenForTest should be > 0L
      GroupByKeySpill.lastDirectoryForTest should startWith(dir.toString)
      EngineConfig.get shouldBe base
      SpillStore.listForTest(dir) shouldBe Vector.empty[Path]
    finally
      engine.close()
      GroupByKeySpill.resetForTest()
      SpillStore.listForTest(dir).foreach(path => Files.deleteIfExists(path))
      Files.deleteIfExists(dir)
  }

  "two engines" should "run concurrently with their own confs" in {
    val spillDir = Files.createTempDirectory("scarlet-engine-concurrent-spill")
    val smallConf = base.copy(
      threadPoolSize = 2,
      columnarBatchSize = 4,
      defaultPartitions = 2,
      spillEnabled = true,
      spillBudgetBytes = 1L,
      spillDirectory = spillDir.toString,
    )
    val largeConf =
      base.copy(threadPoolSize = 3, columnarBatchSize = 512, defaultPartitions = 5)
    val small = ScarletEngineAccess(smallConf)
    val large = ScarletEngineAccess(largeConf)
    val data = DatasetPlans.ofInts(Array.tabulate(64)(identity), 4)
    val wide = DatasetPlans
      .ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 1, 2, 2)),
          WideInput.ints("v", Array(10, 20, 30, 40)),
        ),
        2,
      )
      .groupColumns(0, 1)
    val failures = new AtomicReference[Option[Throwable]](None)
    def run(engine: ScarletEngine): Unit =
      engine.scoped(EngineConfig.get) shouldBe ScarletEngineAccess.conf(engine)
      (0 until 20).foreach { _ =>
        engine.count(data) shouldBe 64L
        engine.collect(data).toSeq.sorted shouldBe (0 until 64)
        val measured = engine.collectMeasured(wide)
        if ScarletEngineAccess.conf(engine).spillEnabled then
          measured.metrics.spillFileCount should be > 0L
        else measured.metrics.spillFileCount shouldBe 0L
      }
    def guard(body: => Unit): Unit =
      try body
      catch case failed: Exception => failures.set(Some(failed))
    val pool = Executors.newFixedThreadPool(2)
    try
      val jobSmall: Runnable = () => guard(run(small))
      val jobLarge: Runnable = () => guard(run(large))
      val futureSmall = pool.submit(jobSmall)
      val futureLarge = pool.submit(jobLarge)
      futureSmall.get(60L, TimeUnit.SECONDS)
      futureLarge.get(60L, TimeUnit.SECONDS)
      withClue(s"engine worker failure: ${failures.get()}") {
        failures.get().isEmpty shouldBe true
      }
      EngineConfig.get shouldBe base
      SpillStore.listForTest(spillDir) shouldBe Vector.empty[Path]
    finally
      pool.shutdownNow()
      small.close()
      large.close()
      SpillStore.listForTest(spillDir).foreach(path => Files.deleteIfExists(path))
      Files.deleteIfExists(spillDir)
  }

  "close" should "be idempotent, refuse later actions, and keep a borrowed pool running" in {
    val executor = Executors.newFixedThreadPool(2)
    val borrowed = ScarletEngineAccess(base, executor)
    val owned = ScarletEngineAccess(base)
    try
      borrowed.count(DatasetPlans.fromIterable(Seq(1, 2, 3), 2)) shouldBe 3L
      owned.count(DatasetPlans.fromIterable(Seq(4, 5, 6), 2)) shouldBe 3L
      borrowed.close()
      borrowed.close()
      owned.close()
      owned.close()
      borrowed.isClosed shouldBe true
      owned.isClosed shouldBe true
      executor.isShutdown shouldBe false
      val ping: Runnable = () => ()
      executor.submit(ping).get(30L, TimeUnit.SECONDS)
      val failed = intercept[IllegalStateException] {
        borrowed.collect(DatasetPlans.fromIterable(Seq(7), 1))
      }
      failed.getMessage should include("closed")
      intercept[IllegalStateException] { owned.scoped(1) }
      DatasetPlans.fromIterable(Seq(8, 9), 2).collect().toSeq.sorted shouldBe Seq(8, 9)
      EngineConfig.get shouldBe base
    finally
      executor.shutdownNow()
      borrowed.close()
      owned.close()
  }

  "WorkerLocals" should "clear a conf override when the snapshot has none" in {
    val captured = WorkerLocals.snapshot()
    val overridden = base.copy(threadPoolSize = 9, columnarBatchSize = 7)
    EngineConfig.withOverride(overridden) {
      EngineConfig.get.threadPoolSize shouldBe 9
      WorkerLocals.using(captured) {
        EngineConfig.get.threadPoolSize shouldBe base.threadPoolSize
        EngineConfig.get.columnarBatchSize shouldBe base.columnarBatchSize
      }
      EngineConfig.get.threadPoolSize shouldBe 9
      EngineConfig.get.columnarBatchSize shouldBe overridden.columnarBatchSize
    }
    EngineConfig.get.threadPoolSize shouldBe base.threadPoolSize
  }

  "the Dataset factories" should "build collections the engine and the facade both run" in {
    val engine = ScarletEngineAccess(base)
    try
      val ints = DatasetPlans.ofInts(Array(3, 1, 2), 2)
      engine.collect(ints).toSeq.sorted shouldBe Seq(1, 2, 3)
      ints.collect().toSeq.sorted shouldBe Seq(1, 2, 3)
      engine.count(ints) shouldBe 3L
      val strings = DatasetPlans.ofStrings(Array("a", "b"), 2)
      engine.collect(strings).toSeq shouldBe Seq("a", "b")
      val pairs = DatasetPlans.ofIntPairs(Array(1, 2), Array(10, 20), 2)
      engine.count(pairs) shouldBe 2L
      val wide = DatasetPlans.ofColumns(Vector(WideInput.ints("n", Array(1, 2))), 1)
      engine.count(wide) shouldBe 2L
      engine.countMeasured(ints).result shouldBe 3L
    finally engine.close()
  }

  "the SQL entry points" should "run under an engine and match the facade" in {
    val engine = ScarletEngineAccess(base.copy(columnarBatchSize = 32))
    val tables = Map(
      "sales" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("id", Array(1, 2, 3)),
          WideInput.ints("amount", Array(10, 20, 30)),
        ),
        2,
      ),
    )
    try
      val viaEngine = engine.scoped(Sql.run("select sum(amount) from sales", tables))
      val viaFacade = Sql.run("select sum(amount) from sales", tables)
      (viaEngine, viaFacade) match
        case (QueryResult.Value(Some(engineTotal), _), QueryResult.Value(Some(facadeTotal), _)) =>
          engineTotal shouldBe facadeTotal
          engineTotal shouldBe 60L
        case _ => fail("expected scalar results")
      engine.scoped(
        Sql.run("select sum(amount) from sales", tables, Seq.empty, QueryOptions()),
      ) match
        case QueryResult.Value(Some(total), _) => total shouldBe 60L
        case QueryResult.Value(None, _) => fail("expected a scalar value")
        case _ => fail("expected a scalar result")
      engine.scoped(Sql.explain("select amount from sales where amount > 5", tables)) should
        include("plan:")
      EngineConfig.get shouldBe base
    finally engine.close()
  }

end TestScarletEngine
