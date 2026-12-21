package externaluser

import java.nio.file.Files
import java.util.concurrent.{Callable, CancellationException, CountDownLatch, Executors, TimeUnit}

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset, ScarletEngine}
import com.ewoodbury.scarlet.core.{
  CancellationToken,
  EngineConfig,
  MemoryLimitExceededException,
  QueryOptions,
  RowLimitExceededException,
}
import com.ewoodbury.scarlet.javaapi.{
  QueryOptions as JavaOptions,
  ScarletEngine as JavaEngine,
  Table,
}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Per-query row limits from outside `com.ewoodbury.scarlet`, and one shared engine under
 * cancellation, row limits, memory pressure, and spill. Spill stays off except inside the spill
 * case, and that case leaves no spill file behind.
 */
class TestExternalUserRowLimits extends AnyFunSuite with Matchers:

  test("a non-positive row limit is rejected and a default limit changes nothing") {
    an[IllegalArgumentException] should be thrownBy QueryOptions(maxInputRows = Some(0L))
    an[IllegalArgumentException] should be thrownBy QueryOptions(maxResultRows = Some(-1L))
    an[IllegalArgumentException] should be thrownBy JavaOptions.builder().maxInputRows(0L).build()
    val rows = Dataset(Seq(1, 2, 3), 2)
    rows.collect(QueryOptions()).toSeq shouldBe rows.collect().toSeq
    rows.count(QueryOptions(maxResultRows = Some(1L))) shouldBe 3L
    rows
      .collect(QueryOptions(maxInputRows = Some(3L), maxResultRows = Some(3L)))
      .toSeq shouldBe Seq(1, 2, 3)
  }

  test("maxInputRows and maxResultRows name the limit they trip") {
    val rows = Dataset(Seq(1, 2, 3), 2)
    val input = intercept[RowLimitExceededException] {
      rows.collect(QueryOptions(maxInputRows = Some(2L)))
    }
    input.limitRows shouldBe 2L
    input.observedRows shouldBe 3L
    input.getMessage should include("input row limit exceeded")
    input.getMessage should include("limit is 2 rows")

    val result = intercept[RowLimitExceededException] {
      rows.collect(QueryOptions(maxResultRows = Some(1L)))
    }
    result.limitRows shouldBe 1L
    result.observedRows shouldBe 3L
    result.getMessage should include("result row limit exceeded")

    rows
      .filter((value: Int) => value > 2)
      .collect(QueryOptions(maxResultRows = Some(1L)))
      .toSeq shouldBe Seq(3)
    intercept[RowLimitExceededException] {
      rows.count(QueryOptions(maxInputRows = Some(1L)))
    }

    val sales = Dataset.fromColumns(
      Vector(
        Column.int32("id", Array(1, 2, 3)),
        Column.int32("amount", Array(10, 20, 30)),
      ),
      2,
    )
    Sql.run(
      "select id from sales",
      Map("sales" -> sales),
      QueryOptions(maxResultRows = Some(1L)),
    ) match
      case QueryResult.Rows(out) =>
        intercept[RowLimitExceededException] {
          out.collect()
        }
      case QueryResult.Value(value, _) => fail(s"expected rows, got $value")
  }

  test("the Java builder trips the same input limit") {
    val table = Table.builder().int32("id", Array(1, 2, 3)).build()
    val engine = JavaEngine.create()
    try
      val limited = JavaOptions.builder().maxInputRows(1L).build()
      val thrown = intercept[RowLimitExceededException] {
        val _ = engine.collect(table, limited)
      }
      thrown.getMessage should include("limit is 1 rows")
      engine.collect(table).length shouldBe 3
    finally engine.close()
  }

  test("one shared engine isolates row limits, cancellation, and memory pressure") {
    val engine = ScarletEngine(
      EngineConfig.get.copy(
        columnarExecution = true,
        columnarBatchSize = 64,
        threadPoolSize = 4,
        defaultPartitions = 2,
        spillEnabled = false,
      ),
    )
    val rows = Dataset(Seq(1, 2, 3, 4), 2)
    val sales = Dataset.fromColumns(
      Vector(
        Column.int32("k", Array(1, 1, 2, 2, 3, 3)),
        Column.int32("v", Array(10, 20, 30, 40, 50, 60)),
      ),
      2,
    )
    val grouped = Sql.run(
      "select k, sum(v) as total from sales group by k",
      Map("sales" -> sales),
    ) match
      case QueryResult.Rows(out) => out
      case QueryResult.Value(value, _) => fail(s"expected rows, got $value")
    val token = CancellationToken()
    token.cancel()
    val start = new CountDownLatch(1)
    val pool = Executors.newFixedThreadPool(4)
    def run(body: => String): Callable[String] = () =>
      val _ = start.await(5L, TimeUnit.SECONDS)
      try body
      catch
        case failed: RowLimitExceededException => s"rows:${failed.limitRows}"
        case _: MemoryLimitExceededException => "memory"
        case _: CancellationException => "cancelled"
        case other => s"unexpected:${other.getClass.getName}:${other.getMessage}"
    try
      val plain = pool.submit(run {
        engine.collect(rows).toSeq.mkString(",")
      })
      val limited = pool.submit(run {
        val _ = engine.collect(rows, QueryOptions(maxInputRows = Some(1L)))
        "no-throw"
      })
      val memory = pool.submit(run {
        val _ = engine.collect(grouped, QueryOptions(memoryLimitBytes = Some(1L)))
        "no-throw"
      })
      val cancelled = pool.submit(run {
        val _ = engine.collect(rows, QueryOptions(cancellation = Some(token)))
        "no-throw"
      })
      start.countDown()
      plain.get(30L, TimeUnit.SECONDS) shouldBe "1,2,3,4"
      limited.get(30L, TimeUnit.SECONDS) shouldBe "rows:1"
      memory.get(30L, TimeUnit.SECONDS) shouldBe "memory"
      cancelled.get(30L, TimeUnit.SECONDS) shouldBe "cancelled"
      engine.collect(rows).toSeq shouldBe Seq(1, 2, 3, 4)
      engine.isClosed shouldBe false
    finally
      pool.shutdownNow()
      engine.close()
  }

  test("a spilling query on one shared engine leaves no spill file") {
    val dir = Files.createTempDirectory("scarlet-row-limit-spill")
    val engine = ScarletEngine(
      EngineConfig.get.copy(
        spillEnabled = true,
        spillBudgetBytes = 1L,
        spillDirectory = dir.toString,
        columnarBatchSize = 1024,
        defaultPartitions = 4,
      ),
    )
    val rows = Dataset(Seq(1, 2, 3), 1)
    val sales = Dataset.fromColumns(
      Vector(
        Column.int32("k", Array(1, 1, 2, 2)),
        Column.int32("v", Array(10, 20, 30, 40)),
      ),
      2,
    )
    val grouped = Sql.run("select k, sum(v) as s from t group by k", Map("t" -> sales)) match
      case QueryResult.Rows(out) => out
      case QueryResult.Value(value, _) => fail(s"expected rows, got $value")
    try
      val spilled = engine.collectMeasured(grouped)
      spilled.metrics.spillFileCount should be > 0L
      spilled.result.toSeq should have size 2
      engine.collect(rows, QueryOptions(maxResultRows = Some(3L))).toSeq shouldBe Seq(1, 2, 3)
      val listed = Files.list(dir)
      try listed.count() shouldBe 0L
      finally listed.close()
    finally
      engine.close()
      val left = Files.list(dir)
      try left.forEach((path: java.nio.file.Path) => Files.deleteIfExists(path))
      finally left.close()
      Files.deleteIfExists(dir)
  }
