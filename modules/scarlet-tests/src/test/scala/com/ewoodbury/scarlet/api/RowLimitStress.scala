package com.ewoodbury.scarlet.api

import java.nio.file.Files
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}
import java.util.concurrent.{Callable, CancellationException, CountDownLatch, Executors, TimeUnit}

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.internal.ScarletEngineAccess
import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.javaapi.{
  QueryOptions as JavaOptions,
  ScarletEngine as JavaEngine,
  Table,
}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Per-query row limits from outside `com.ewoodbury.scarlet`, including rows a [[TableSource]]
 * actually yields. One run cancels a query after it has started and, beside it, trips row limits,
 * trips a memory limit, and spills. The spill directory is empty when those queries finish.
 */
class TestExternalUserRowLimits extends AnyFunSuite with Matchers:

  test("a non-positive row limit is rejected and a default limit changes nothing") {
    an[IllegalArgumentException] should be thrownBy QueryOptions(maxInputRows = Some(0L))
    an[IllegalArgumentException] should be thrownBy QueryOptions(maxResultRows = Some(-1L))
    an[IllegalArgumentException] should be thrownBy JavaOptions.builder().maxInputRows(0L).build()
    val rows = Dataset.from(Seq(1, 2, 3))
    rows.collect(QueryOptions()).toSeq shouldBe rows.collect().toSeq
    rows.count(QueryOptions(maxResultRows = Some(1L))) shouldBe 3L
    rows
      .collect(QueryOptions(maxInputRows = Some(3L), maxResultRows = Some(3L)))
      .toSeq shouldBe Seq(1, 2, 3)
  }

  test("maxInputRows and maxResultRows name the limit they trip") {
    val rows = Dataset.from(Seq(1, 2, 3))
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
    )
    Sql.run(
      "select id from sales",
      Map("sales" -> sales),
      Seq.empty,
      QueryOptions(maxResultRows = Some(1L)),
    ) match
      case QueryResult.Rows(out) =>
        intercept[RowLimitExceededException] {
          out.collect()
        }
      case QueryResult.Value(Some(value), _) => fail(s"expected rows, got $value")
      case QueryResult.Value(None, _) => fail("expected a scalar value")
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

  test("maxInputRows counts rows a TableSource yields and closes the cursor") {
    val atLimit = new AtomicInteger(0)
    Dataset
      .fromSource(oneBatch(Array(1, 2, 3, 4), atLimit))
      .collect(QueryOptions(maxInputRows = Some(4L)))
      .size shouldBe 4
    atLimit.get() shouldBe 1

    val over = new AtomicInteger(0)
    val thrown = intercept[RowLimitExceededException] {
      val _ = Dataset
        .fromSource(oneBatch(Array(1, 2, 3, 4), over))
        .collect(QueryOptions(maxInputRows = Some(3L)))
    }
    thrown.limitRows shouldBe 3L
    thrown.observedRows shouldBe 4L
    thrown.getMessage should include("input row limit exceeded")
    thrown.getMessage should include("limit is 3 rows")
    over.get() shouldBe 1

    val batchesAt = new AtomicInteger(0)
    Dataset
      .fromSource(rowBatches(Array(1, 2, 3, 4), batchesAt))
      .collect(QueryOptions(maxInputRows = Some(4L)))
      .size shouldBe 4
    batchesAt.get() shouldBe 1

    val batchesOver = new AtomicInteger(0)
    val crossed = intercept[RowLimitExceededException] {
      val _ = Dataset
        .fromSource(rowBatches(Array(1, 2, 3, 4), batchesOver))
        .collect(QueryOptions(maxInputRows = Some(3L)))
    }
    crossed.limitRows shouldBe 3L
    crossed.observedRows shouldBe 4L
    batchesOver.get() shouldBe 1
  }

  test("row limits, mid-query cancellation, memory pressure, and spill run together") {
    val dir = Files.createTempDirectory("scarlet-row-limit-spill")
    val plain = ScarletEngineAccess(
      EngineConfig.get.copy(
        columnarExecution = true,
        columnarBatchSize = 64,
        threadPoolSize = 8,
        defaultPartitions = 2,
        spillEnabled = false,
      ),
    )
    val spilling = ScarletEngineAccess(
      EngineConfig.get.copy(
        spillEnabled = true,
        spillBudgetBytes = 1L,
        spillDirectory = dir.toString,
        columnarBatchSize = 1024,
        defaultPartitions = 4,
        threadPoolSize = 8,
      ),
    )
    val rows = Dataset.from(Seq(1, 2, 3, 4))
    val memorySales = Dataset.fromColumns(
      Vector(
        Column.int32("k", Array(1, 1, 2, 2, 3, 3)),
        Column.int32("v", Array(10, 20, 30, 40, 50, 60)),
      ),
    )
    val memoryGrouped = Sql.run(
      "select k, sum(v) as total from sales group by k",
      Map("sales" -> memorySales),
    ) match
      case QueryResult.Value(None, _) => fail("expected a scalar value")
      case QueryResult.Rows(out) => out
      case QueryResult.Value(Some(value), _) => fail(s"expected rows, got $value")
    val spillSales = Dataset.fromColumns(
      Vector(
        Column.int32("k", Array(1, 1, 2, 2)),
        Column.int32("v", Array(10, 20, 30, 40)),
      ),
    )
    val spillGrouped = Sql.run(
      "select k, sum(v) as s from t group by k",
      Map("t" -> spillSales),
    ) match
      case QueryResult.Value(None, _) => fail("expected a scalar value")
      case QueryResult.Rows(out) => out
      case QueryResult.Value(Some(value), _) => fail(s"expected rows, got $value")
    val entered = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    val slow = Dataset.from(Seq(1, 2, 3, 4)).map { (value: Int) =>
      val _ = entered.countDown()
      val _ = release.await(30L, TimeUnit.SECONDS)
      value
    }
    val token = CancellationToken()
    val start = new CountDownLatch(1)
    val pool = Executors.newFixedThreadPool(16)
    def run(body: => String): Callable[String] = () =>
      val _ = start.await(30L, TimeUnit.SECONDS)
      try body
      catch
        case failed: RowLimitExceededException => s"rows:${failed.limitRows}"
        case _: MemoryLimitExceededException => "memory"
        case _: CancellationException => "cancelled"
        case other =>
          val message = Option(other.getMessage).getOrElse("")
          s"unexpected:${other.getClass.getName}:$message"
    val tasks = Vector.fill(4)(run {
      plain.collect(rows).toSeq.mkString(",")
    }) ++ Vector.fill(2)(run {
      val _ = plain.collect(rows, QueryOptions(maxInputRows = Some(1L)))
      "no-throw"
    }) ++ Vector.fill(2)(run {
      val _ = plain.collect(rows, QueryOptions(maxResultRows = Some(1L)))
      "no-throw"
    }) ++ Vector.fill(2)(run {
      val _ = plain.collect(memoryGrouped, QueryOptions(memoryLimitBytes = Some(1L)))
      "no-throw"
    }) ++ Vector(
      run {
        val _ = plain.collect(slow, QueryOptions(cancellation = Some(token)))
        "no-throw"
      },
      run {
        val _ = entered.await(30L, TimeUnit.SECONDS)
        token.cancel()
        release.countDown()
        "signalled"
      },
    ) ++ Vector.fill(4)(run {
      val measured = spilling.collectMeasured(spillGrouped)
      val files = measured.metrics.spillFileCount
      if measured.result.size == 2 && files > 0L then "spilled" else s"spill-miss:${files}"
    })
    try
      val futures = tasks.map(task => pool.submit(task))
      tasks.size shouldBe 16
      start.countDown()
      val results = futures.map(_.get(60L, TimeUnit.SECONDS))
      results.count(_ == "1,2,3,4") shouldBe 4
      results.count(_ == "rows:1") shouldBe 4
      results.count(_ == "memory") shouldBe 2
      results.count(_ == "cancelled") shouldBe 1
      results.count(_ == "signalled") shouldBe 1
      results.count(_ == "spilled") shouldBe 4
      val listed = Files.list(dir)
      try listed.count() shouldBe 0L
      finally listed.close()
      plain.collect(rows).toSeq shouldBe Seq(1, 2, 3, 4)
      spilling.collect(rows).toSeq shouldBe Seq(1, 2, 3, 4)
      plain.isClosed shouldBe false
      spilling.isClosed shouldBe false
    finally
      release.countDown()
      pool.shutdownNow()
      plain.close()
      spilling.close()
      val left = Files.list(dir)
      try left.forEach((path: java.nio.file.Path) => Files.deleteIfExists(path))
      finally left.close()
      Files.deleteIfExists(dir)
  }

  private def oneBatch(ids: Array[Int], closed: AtomicInteger): TableSource =
    new TableSource:
      val schema: Vector[ColumnField] = Vector(ColumnField("id", ColumnKind.Int32))
      def scan(projection: Option[Seq[String]], limit: Option[Long]): ColumnarCursor =
        val _ = projection
        val _ = limit
        new ColumnarCursor:
          private val open = new AtomicBoolean(true)
          private val served = new AtomicBoolean(false)
          def hasNext: Boolean = open.get() && !served.get()
          def next(): ColumnarBatch =
            if !hasNext then throw new NoSuchElementException("columnar cursor is exhausted")
            val _ = served.set(true)
            Column.batch(Vector(Column.int32("id", ids)))
          def close(): Unit =
            if open.compareAndSet(true, false) then
              val _ = closed.incrementAndGet()

  private def rowBatches(ids: Array[Int], closed: AtomicInteger): TableSource =
    new TableSource:
      val schema: Vector[ColumnField] = Vector(ColumnField("id", ColumnKind.Int32))
      def scan(projection: Option[Seq[String]], limit: Option[Long]): ColumnarCursor =
        val _ = projection
        val _ = limit
        new ColumnarCursor:
          private val open = new AtomicBoolean(true)
          private val index = new AtomicInteger(0)
          def hasNext: Boolean = open.get() && index.get() < ids.length
          def next(): ColumnarBatch =
            if !hasNext then throw new NoSuchElementException("columnar cursor is exhausted")
            val row = ids(index.getAndIncrement())
            Column.batch(Vector(Column.int32("id", Array(row))))
          def close(): Unit =
            if open.compareAndSet(true, false) then
              val _ = closed.incrementAndGet()
