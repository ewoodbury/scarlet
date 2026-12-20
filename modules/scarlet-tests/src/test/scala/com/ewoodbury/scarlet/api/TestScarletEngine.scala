package com.ewoodbury.scarlet.api

import java.nio.file.{Files, Path}
import java.util.concurrent.atomic.AtomicReference
import java.util.concurrent.{CountDownLatch, Executors, TimeUnit}

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.{GroupByKeySpill, SpillStore}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/**
 * The engine lifecycle from inside `com.ewoodbury.scarlet`: an engine action runs under the
 * engine's conf and runtime on the calling thread and restores the process state, the worker
 * snapshot carries the engine conf to pool workers, two engines with different confs run
 * concurrently without touching the process globals, close is idempotent, refuses later actions,
 * and leaves a borrowed pool running, and the SQL entry points run under an engine.
 */
class TestScarletEngine extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private val original = ScarletConf.get
  private val base = original.copy(
    columnarExecution = true,
    columnarBatchSize = 64,
    threadPoolSize = 2,
    defaultShufflePartitions = 2,
    spillEnabled = false,
  )

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    ScarletConf.set(base)

  override def afterEach(): Unit =
    ScarletConf.set(original)
    ()

  "an engine action" should "run under the engine conf and restore the process conf" in {
    val engineConf = base.copy(threadPoolSize = 1, columnarBatchSize = 8)
    val engine = ScarletEngine(engineConf)
    try
      engine.isClosed shouldBe false
      engine.scoped(ScarletConf.get) shouldBe engineConf
      engine.collect(DistCollection(Seq(1, 2, 3, 4), 2)).toSeq.sorted shouldBe Seq(1, 2, 3, 4)
      ScarletConf.get shouldBe base
    finally engine.close()
  }

  it should "restore a previous thread override when it ends" in {
    val outerConf = base.copy(threadPoolSize = 3)
    val innerConf = base.copy(columnarBatchSize = 5)
    val engine = ScarletEngine(innerConf)
    try
      ScarletConf.withOverride(outerConf) {
        engine.scoped { ScarletConf.get shouldBe innerConf }
        ScarletConf.get shouldBe outerConf
      }
      ScarletConf.get shouldBe base
    finally engine.close()
  }

  "the worker snapshot" should "carry the engine conf to another thread" in {
    val engineConf = base.copy(columnarBatchSize = 7)
    val _ = ScarletRuntime.get
    val seen = new AtomicReference[Option[ScarletConf]](None)
    val done = new CountDownLatch(1)
    ScarletConf.withOverride(engineConf) {
      val captured = WorkerLocals.snapshot()
      val worker = new Thread(() =>
        WorkerLocals.using(captured) {
          seen.set(Some(ScarletConf.get))
          done.countDown()
        },
      )
      worker.start()
      done.await(30L, TimeUnit.SECONDS) shouldBe true
    }
    seen.get() shouldBe Some(engineConf)
    ScarletConf.get shouldBe base
  }

  "an engine spill" should "write under the engine's directory and leave the process conf alone" in {
    val dir = Files.createTempDirectory("scarlet-engine-spill")
    val engine = ScarletEngine(
      base.copy(
        spillEnabled = true,
        // The proven group-spill shape: a batch of at most four rows estimates at the budget,
        // and the nine-row bucket estimates above it, so the exchange bucket spills in runs.
        spillBudgetBytes = GroupByKeySpill.inputRowBytes(4L),
        spillDirectory = dir.toString,
        columnarBatchSize = 4,
        defaultShufflePartitions = 1,
      ),
    )
    GroupByKeySpill.resetForTest()
    try
      val keys = Array.tabulate(9)(identity)
      val values = Array.tabulate(9)(key => key * 2)
      val grouped = DistCollection.ofIntPairs(keys, values, 1).groupByKey
      val rows = engine.collect(grouped).toSeq.map { (key, values) =>
        key -> values.toSeq
      }
      rows.toMap shouldBe (0 until 9).map(key => key -> Seq(key * 2)).toMap
      GroupByKeySpill.filesWrittenForTest should be > 0L
      GroupByKeySpill.lastDirectoryForTest should startWith(dir.toString)
      ScarletConf.get shouldBe base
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
      defaultShufflePartitions = 2,
      spillEnabled = true,
      spillBudgetBytes = 1L,
      spillDirectory = spillDir.toString,
    )
    val largeConf =
      base.copy(threadPoolSize = 3, columnarBatchSize = 512, defaultShufflePartitions = 5)
    val small = ScarletEngine(smallConf)
    val large = ScarletEngine(largeConf)
    val data = DistCollection.ofInts(Array.tabulate(64)(identity), 4)
    val wide = DistCollection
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
      engine.scoped(ScarletConf.get) shouldBe engine.conf
      (0 until 20).foreach { _ =>
        engine.count(data) shouldBe 64L
        engine.collect(data).toSeq.sorted shouldBe (0 until 64)
        val measured = engine.collectMeasured(wide)
        if engine.conf.spillEnabled then measured.metrics.spillFileCount should be > 0L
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
      ScarletConf.get shouldBe base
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
    val borrowed = ScarletEngine(base, executor)
    val owned = ScarletEngine(base)
    try
      borrowed.count(DistCollection(Seq(1, 2, 3), 2)) shouldBe 3L
      owned.count(DistCollection(Seq(4, 5, 6), 2)) shouldBe 3L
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
        borrowed.collect(DistCollection(Seq(7), 1))
      }
      failed.getMessage should include("closed")
      intercept[IllegalStateException] { owned.scoped(1) }
      DistCollection(Seq(8, 9), 2).collect().toSeq.sorted shouldBe Seq(8, 9)
      ScarletConf.get shouldBe base
    finally
      executor.shutdownNow()
      borrowed.close()
      owned.close()
  }

  "WorkerLocals" should "clear a conf override when the snapshot has none" in {
    val captured = WorkerLocals.snapshot()
    val overridden = base.copy(threadPoolSize = 9, columnarBatchSize = 7)
    ScarletConf.withOverride(overridden) {
      ScarletConf.get.threadPoolSize shouldBe 9
      WorkerLocals.using(captured) {
        ScarletConf.get.threadPoolSize shouldBe base.threadPoolSize
        ScarletConf.get.columnarBatchSize shouldBe base.columnarBatchSize
      }
      ScarletConf.get.threadPoolSize shouldBe 9
      ScarletConf.get.columnarBatchSize shouldBe overridden.columnarBatchSize
    }
    ScarletConf.get.threadPoolSize shouldBe base.threadPoolSize
  }

  "the engine factories" should "build collections the engine and the facade both run" in {
    val engine = ScarletEngine(base)
    try
      val ints = engine.ofInts(Array(3, 1, 2), 2)
      engine.collect(ints).toSeq.sorted shouldBe Seq(1, 2, 3)
      ints.collect().toSeq.sorted shouldBe Seq(1, 2, 3)
      engine.count(ints) shouldBe 3L
      val strings = engine.ofStrings(Array("a", "b"), 2)
      engine.collect(strings).toSeq shouldBe Seq("a", "b")
      val pairs = engine.ofIntPairs(Array(1, 2), Array(10, 20), 2)
      engine.count(pairs) shouldBe 2L
      val wide = engine.ofColumns(Vector(WideInput.ints("n", Array(1, 2))), 1)
      engine.count(wide) shouldBe 2L
      engine.countMeasured(ints).result shouldBe 3L
    finally engine.close()
  }

  "the SQL entry points" should "run under an engine and match the facade" in {
    val engine = ScarletEngine(base.copy(columnarBatchSize = 32))
    val tables = Map(
      "sales" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("id", Array(1, 2, 3)),
          WideInput.ints("amount", Array(10, 20, 30)),
        ),
        2,
      ),
    )
    try
      val viaEngine = Sql.run(engine, "select sum(amount) from sales", tables)
      val viaFacade = Sql.run("select sum(amount) from sales", tables)
      (viaEngine, viaFacade) match
        case (SqlResult.Value(engineTotal, _), SqlResult.Value(facadeTotal, _)) =>
          engineTotal shouldBe facadeTotal
          engineTotal shouldBe 60L
        case _ => fail("expected scalar results")
      Sql.run(engine, "select sum(amount) from sales", tables, QueryOptions()) match
        case SqlResult.Value(total, _) => total shouldBe 60L
        case _ => fail("expected a scalar result")
      Sql.explain(engine, "select amount from sales where amount > 5", tables) should
        include("plan:")
      ScarletConf.get shouldBe base
    finally engine.close()
  }

end TestScarletEngine
