package com.ewoodbury.scarlet.api

import java.nio.file.Files
import java.util.concurrent.atomic.AtomicReference
import java.util.concurrent.{
  CancellationException,
  CountDownLatch,
  ExecutionException,
  Executors,
  TimeUnit,
}

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.internal.ScarletEngineAccess
import com.ewoodbury.scarlet.api.{Column, Dataset, ScarletEngine}
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.core.{CancellationToken, QueryOptions}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * The engine API from a package outside `com.ewoodbury.scarlet`: two engines with different confs
 * run concurrently and return correct results, a spilling engine reports its spill in its own
 * measured metrics while the process conf stays untouched, a smaller engine batch size publishes
 * more batches for the same data, close is isolated from the other engines and the static facade,
 * a borrowed host pool outlives the engine, and the SQL entry points run under an engine.
 */
class TestExternalUserEngine extends AnyFunSuite with Matchers:

  private val base = EngineConfig.get.copy(
    columnarExecution = true,
    columnarBatchSize = 64,
    threadPoolSize = 2,
    defaultPartitions = 2,
    spillEnabled = false,
  )

  test("two engines with different confs run concurrently and return correct results") {
    val small = ScarletEngineAccess(
      base.copy(threadPoolSize = 2, columnarBatchSize = 4, defaultPartitions = 2),
    )
    val large = ScarletEngineAccess(
      base.copy(threadPoolSize = 3, columnarBatchSize = 512, defaultPartitions = 5),
    )
    val data = Dataset.ofInts(Array.tabulate(64)(identity))
    val failures = new AtomicReference[Option[Throwable]](None)
    def run(engine: ScarletEngine): Unit =
      (0 until 20).foreach { _ =>
        engine.count(data) shouldBe 64L
        engine.collect(data).toSeq.sorted shouldBe (0 until 64)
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
    finally
      pool.shutdownNow()
      small.close()
      large.close()
  }

  test("a spilling engine reports its spill and the process conf stays untouched") {
    val dir = Files.createTempDirectory("scarlet-engine-external-spill")
    val processConf = EngineConfig.get
    val spilling = ScarletEngineAccess(
      base.copy(
        spillEnabled = true,
        spillBudgetBytes = 1L,
        spillDirectory = dir.toString,
        columnarBatchSize = 1024,
        defaultPartitions = 4,
      ),
    )
    val quiet = ScarletEngineAccess(base)
    try
      val grouped = Dataset.fromColumns(
        Vector(
          Column.int32("k", Array(1, 1, 2, 2)),
          Column.int32("v", Array(10, 20, 30, 40)),
        ),
      )
      val wide = Sql.run("select k, sum(v) as s from t group by k", Map("t" -> grouped)) match
        case QueryResult.Rows(rows) => rows
        case QueryResult.Value(Some(value), _) => fail(s"expected rows, got $value")
        case QueryResult.Value(None, _) => fail("expected a scalar value")
      val spilled = spilling.collectMeasured(wide)
      spilled.metrics.spillFileCount should be > 0L
      spilled.metrics.spillByteCount should be > 0L
      quiet.collectMeasured(wide).metrics.spillFileCount shouldBe 0L
      EngineConfig.get shouldBe processConf
      Files.list(dir).count() shouldBe 0L
    finally
      spilling.close()
      quiet.close()
      Files.list(dir).forEach((path: java.nio.file.Path) => Files.deleteIfExists(path))
      Files.deleteIfExists(dir)
  }

  test("a smaller engine batch size publishes more batches for the same data") {
    val fine = ScarletEngineAccess(base.copy(columnarBatchSize = 4))
    val coarse = ScarletEngineAccess(base.copy(columnarBatchSize = 8192))
    try
      val data = Dataset.ofInts(Array.tabulate(64)(identity)).map(_ + 1)
      val fineBatches = fine.collectMeasured(data).metrics.publishedBatches
      val coarseBatches = coarse.collectMeasured(data).metrics.publishedBatches
      fineBatches should be > coarseBatches
    finally
      fine.close()
      coarse.close()
  }

  test("closing one engine leaves the others and the static facade working") {
    val first = ScarletEngineAccess(base)
    val second = ScarletEngineAccess(base.copy(threadPoolSize = 3))
    first.close()
    first.close()
    first.isClosed shouldBe true
    an[IllegalStateException] should be thrownBy first.collect(Dataset.from(Seq(1)))
    second.count(Dataset.from(Seq(2, 3))) shouldBe 2L
    Dataset.from(Seq(4, 5)).collect().toSeq.sorted shouldBe Seq(4, 5)
    second.close()
  }

  test("collectColumns takes per-query options") {
    val engine = ScarletEngineAccess(base)
    val token = CancellationToken()
    token.cancel()
    val rows = Dataset.fromColumns(Vector(Column.int32("id", Array(1, 2, 3))))
    try
      an[CancellationException] should be thrownBy
        engine.collectColumns(rows, QueryOptions(cancellation = Some(token)))
      engine.collectColumns(rows, QueryOptions()).map(_.rowCount).sum shouldBe 3
    finally engine.close()
  }

  test("an in-flight action finishes when the engine closes and the next action is refused") {
    val engine = ScarletEngineAccess(base.copy(threadPoolSize = 2))
    val started = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    val data = Dataset.from(Seq(1, 2, 3, 4)).map { n =>
      started.countDown()
      val _ = release.await(30L, TimeUnit.SECONDS)
      n
    }
    val pool = Executors.newSingleThreadExecutor()
    try
      val future: java.util.concurrent.Future[Seq[Int]] =
        pool.submit(() => engine.collect(data).toSeq.sorted)
      started.await(30L, TimeUnit.SECONDS) shouldBe true
      engine.close()
      engine.isClosed shouldBe true
      release.countDown()
      future.get(30L, TimeUnit.SECONDS) shouldBe Seq(1, 2, 3, 4)
      val failed = intercept[IllegalStateException] {
        engine.collect(Dataset.from(Seq(9)))
      }
      failed.getMessage should include("this ScarletEngine is closed")
    finally
      release.countDown()
      pool.shutdownNow()
      engine.close()
  }

  test("a close racing an action never surfaces RejectedExecutionException") {
    (0 until 12).foreach { _ =>
      val engine = ScarletEngineAccess(base.copy(threadPoolSize = 2))
      val data = Dataset.from(Seq.tabulate(256)(identity)).map(_ + 1)
      val pool = Executors.newSingleThreadExecutor()
      try
        val future = pool.submit(() => engine.collect(data).size)
        engine.close()
        try
          val n = future.get(30L, TimeUnit.SECONDS)
          n shouldBe 256
        catch
          case failed: ExecutionException =>
            failed.getCause shouldBe a[IllegalStateException]
            failed.getCause.getMessage should include("closed")
      finally
        pool.shutdownNow()
        engine.close()
    }
  }

  test("close from inside an action returns and the action finishes") {
    val engine = ScarletEngineAccess(base.copy(threadPoolSize = 2))
    try
      val data = Dataset.from(Seq(1, 2, 3)).map { n =>
        if n == 2 then engine.close()
        n
      }
      engine.collect(data).toSeq.sorted shouldBe Seq(1, 2, 3)
      engine.isClosed shouldBe true
      an[IllegalStateException] should be thrownBy engine.count(Dataset.from(Seq(1)))
    finally engine.close()
  }

  test("a borrowed host pool outlives the engine that used it") {
    val executor = Executors.newFixedThreadPool(2)
    val engine = ScarletEngineAccess(base, executor)
    try
      engine.count(Dataset.from(Seq(1, 2, 3, 4))) shouldBe 4L
      engine.collect(Dataset.ofStrings(Array("a", "b"))).toSeq shouldBe Seq("a", "b")
    finally engine.close()
    executor.isShutdown shouldBe false
    val ping: Runnable = () => ()
    executor.submit(ping).get(30L, TimeUnit.SECONDS)
    executor.shutdownNow()
  }

  test("Dataset-built collections run through the engine and through the static facade") {
    val engine = ScarletEngineAccess(base)
    try
      val ints = Dataset.ofInts(Array(3, 1, 2))
      engine.collect(ints).toSeq.sorted shouldBe Seq(1, 2, 3)
      ints.collect().toSeq.sorted shouldBe Seq(1, 2, 3)
      val pairs = Dataset.ofIntPairs(Array(1, 2), Array(10, 20))
      engine.count(pairs) shouldBe 2L
      val strings = Dataset.ofStrings(Array("a", "b"))
      engine.collect(strings).toSeq shouldBe Seq("a", "b")
      val wide = Dataset.fromColumns(Vector(Column.int32("n", Array(1, 2))))
      engine.count(wide) shouldBe 2L
      engine.countMeasured(ints).result shouldBe 3L
    finally engine.close()
  }

  test("Sql.run with an engine matches the facade and Sql.explain describes the plan") {
    val engine = ScarletEngineAccess(base)
    val tables = Map(
      "sales" -> Dataset.fromColumns(
        Vector(
          Column.int32("id", Array(1, 2, 3)),
          Column.int32("amount", Array(10, 20, 30)),
        ),
      ),
    )
    try
      val processConf = EngineConfig.get
      val viaEngine = engine.scoped(Sql.run("select sum(amount) from sales", tables))
      val viaFacade = Sql.run("select sum(amount) from sales", tables)
      (viaEngine, viaFacade) match
        case (QueryResult.Value(Some(engineTotal), _), QueryResult.Value(Some(facadeTotal), _)) =>
          engineTotal shouldBe facadeTotal
          engineTotal shouldBe 60L
        case _ => fail("expected scalar results")
      engine.scoped(Sql.explain("select amount from sales where amount > 5", tables)) should
        include("plan:")
      EngineConfig.get shouldBe processConf
    finally engine.close()
  }

end TestExternalUserEngine
