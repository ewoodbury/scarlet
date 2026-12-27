package com.ewoodbury.scarlet.api

import java.nio.file.Files
import java.util.concurrent.{CancellationException, CopyOnWriteArrayList}

import scala.jdk.CollectionConverters.*

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.internal.ScarletEngineAccess
import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * The metrics and options-retention API from a package outside `com.ewoodbury.scarlet`: SQL
 * options are retained by the returned rows and overridden by explicit action options, measured
 * metrics carry the query id, the input rows, and the runtime fallback count, and the public
 * listener sees start, end, fallback, and spill events without ever failing the query.
 */
class TestExternalUserMetrics extends AnyFunSuite with Matchers:

  private val base = EngineConfig.get.copy(
    columnarExecution = true,
    columnarBatchSize = 64,
    threadPoolSize = 2,
    defaultPartitions = 2,
    spillEnabled = false,
  )

  private def sales: Dataset[Row] =
    Dataset.fromColumns(
      Vector(
        Column.int32("id", Array(1, 2, 3)),
        Column.int32("amount", Array(10, 20, 30)),
      ),
    )

  /** A plan whose flatMap decode declines on the null pair, so the plan runs on rows. */
  private def fallbackPlan: Dataset[(Int, Int)] =
    Dataset.from(Seq(Option((1, 2)), None)).flatMap {
      case Some((key, value)) => Seq((key, value))
      case None => Seq.empty[(Int, Int)]
    }

  private def rowsOf(result: QueryResult): Dataset[Row] = result match
    case QueryResult.Rows(rows) => rows
    case QueryResult.Value(Some(value), _) =>
      throw new AssertionError(s"expected a row result, got the scalar $value")

    case QueryResult.Value(None, _) => fail("expected a scalar value")
  private def cancelledRows: Dataset[Row] =
    val token = new CancellationToken
    token.cancel()
    rowsOf(
      Sql.run(
        "select id, amount from sales",
        Map("sales" -> sales),
        Seq.empty,
        QueryOptions(cancellation = Some(token)),
      ),
    )

  private class RecordingListener extends QueryMetricsListener:
    val events = new CopyOnWriteArrayList[String]

    override def onQueryStart(queryId: String): Unit =
      val _ = events.add(s"start:$queryId")

    override def onQueryEnd(queryId: String, metrics: ExecutionMetrics): Unit =
      val _ = events.add(s"end:$queryId:${metrics.inputRows}")

    override def onFallback(queryId: String, reason: String): Unit =
      val _ = events.add(s"fallback:$queryId:$reason")

    override def onSpill(queryId: String, bytes: Long): Unit =
      val _ = events.add(s"spill:$queryId:$bytes")

  test("SQL options are retained by the returned rows") {
    val rows = cancelledRows
    an[CancellationException] should be thrownBy rows.collect()
    an[CancellationException] should be thrownBy rows.count()
    an[CancellationException] should be thrownBy rows.collectMeasured()
  }

  test("explicit action options override the retained ones") {
    val rows = cancelledRows
    rows.collect(QueryOptions()).toSeq should have size 3
  }

  test("retention does not follow a transformation") {
    val derived = cancelledRows.filter(_ => true)
    derived.collect().toSeq should have size 3
  }

  test("a run without options is not affected by an earlier retained run") {
    val _ = cancelledRows
    val plain = rowsOf(Sql.run("select amount from sales", Map("sales" -> sales)))
    plain.collect().toSeq should have size 3
  }

  test("measured metrics carry the query id, input rows, and fallback count") {
    val measured = sales.collectMeasured()
    measured.result.toSeq should have size 3
    measured.metrics.queryId.nonEmpty shouldBe true
    measured.metrics.inputRows shouldBe 3L
    measured.metrics.fallbackCount shouldBe 0

    val counted = sales.countMeasured()
    counted.result shouldBe 3L
    counted.metrics.outputRows.isEmpty shouldBe true
    counted.metrics.queryId.nonEmpty shouldBe true
    counted.metrics.inputRows shouldBe 3L
    counted.metrics.fallbackCount shouldBe 0
  }

  test("a planner-declined flatMap is not a runtime fallback") {
    val measured = fallbackPlan.collectMeasured()
    measured.result.toList shouldBe List((1, 2))
    measured.metrics.fallbackCount shouldBe 0
    measured.metrics.columnarPath shouldBe false
    measured.metrics.inputRows shouldBe 2L
  }

  test("a planner-declined map reports no fallback") {
    val measured = Dataset.from(Seq(1, 2, 3)).map(_.toString).collectMeasured()
    measured.result.toList shouldBe List("1", "2", "3")
    measured.metrics.fallbackCount shouldBe 0
    measured.metrics.columnarPath shouldBe false
  }

  test("columnar execution off reports no fallback") {
    val engine = ScarletEngineAccess(base.copy(columnarExecution = false))
    try
      val measured = engine.collectMeasured(sales)
      measured.result.toSeq should have size 3
      measured.metrics.fallbackCount shouldBe 0
      measured.metrics.columnarPath shouldBe false
    finally engine.close()
  }

  test("the listener sees start and end for a measured action") {
    val listener = new RecordingListener
    QueryMetricsListeners.register(listener)
    try
      val measured = sales.collectMeasured()
      val events = listener.events.asScala.toList
      val starts = events.filter(_.startsWith("start:")).map(_.stripPrefix("start:"))
      val ends =
        events.filter(_.startsWith("end:")).map(_.stripPrefix("end:").takeWhile(_ != ':'))
      starts shouldBe List(measured.metrics.queryId)
      ends shouldBe starts
    finally QueryMetricsListeners.unregister(listener)
  }

  test("a planner-declined flatMap fires no onFallback") {
    val listener = new RecordingListener
    QueryMetricsListeners.register(listener)
    try
      val _ = fallbackPlan.collectMeasured()
      listener.events.asScala.toList.filter(_.startsWith("fallback:")) shouldBe empty
    finally QueryMetricsListeners.unregister(listener)
  }

  test("a runtime kernel refusal is counted and reported") {
    assertRuntimeRefusal()
  }

  // The scan classifies from the first cell and the kernel then refuses a later string. The
  // public collection type of that source is Any; the refusal is the runtime fallback the metric
  // counts. A planner decline is covered by the tests above and must stay at zero.
  @SuppressWarnings(Array("org.wartremover.warts.Any"))
  private def assertRuntimeRefusal(): Unit =
    val rows = Seq[Any](1, "a", 3)
    val filtered = Dataset.from(rows).filter((_: Any) => true)
    val listener = new RecordingListener
    QueryMetricsListeners.register(listener)
    try
      val measured = filtered.collectMeasured()
      measured.result.toList shouldBe rows.toList
      measured.metrics.fallbackCount shouldBe 1
      measured.metrics.columnarPath shouldBe true
      val fallbacks = listener.events.asScala.toList.filter(_.startsWith("fallback:"))
      fallbacks should have size 1
      fallbacks.exists(_.contains(measured.metrics.queryId)) shouldBe true
    finally QueryMetricsListeners.unregister(listener)

  test("the listener sees a spill") {
    val spillDir = Files.createTempDirectory("scarlet-metrics-spill")
    val engine = ScarletEngineAccess(
      base.copy(
        columnarBatchSize = 4,
        defaultPartitions = 2,
        spillEnabled = true,
        spillBudgetBytes = 1L,
        spillDirectory = spillDir.toString,
      ),
    )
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
    val listener = new RecordingListener
    QueryMetricsListeners.register(listener)
    try
      val measured = engine.collectMeasured(wide)
      measured.metrics.spillFileCount should be > 0L
      val spills = listener.events.asScala.toList.filter(_.startsWith("spill:"))
      spills should have size 1
    finally
      QueryMetricsListeners.unregister(listener)
      engine.close()
      Files.deleteIfExists(spillDir)
  }

  test("a failing listener does not fail the query") {
    val listener = new QueryMetricsListener:
      override def onQueryStart(queryId: String): Unit = throw new IllegalStateException("boom")
      override def onQueryEnd(queryId: String, metrics: ExecutionMetrics): Unit =
        throw new IllegalStateException("boom")
    QueryMetricsListeners.register(listener)
    try
      val measured = sales.collectMeasured()
      measured.result.toSeq should have size 3
    finally QueryMetricsListeners.unregister(listener)
  }

  test("unregister stops the events") {
    val listener = new RecordingListener
    QueryMetricsListeners.register(listener)
    QueryMetricsListeners.unregister(listener)
    val _ = sales.collectMeasured()
    listener.events.isEmpty shouldBe true
  }

  test("retained SQL options survive garbage collection while the collection is reachable") {
    val rows = cancelledRows
    System.gc()
    an[CancellationException] should be thrownBy rows.collect()
  }
