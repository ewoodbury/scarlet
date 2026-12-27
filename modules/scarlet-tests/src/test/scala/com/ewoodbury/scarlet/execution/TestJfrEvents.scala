package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Path}

import scala.jdk.CollectionConverters.*

import jdk.jfr.Recording
import jdk.jfr.consumer.{RecordedEvent, RecordingFile}
import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.api.internal.{DatasetPlans, ScarletEngineAccess}
import com.ewoodbury.scarlet.columnar.internal.{ColumnBatch, Int32Column, LogicalType, SpillStore}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, ExecutionService, JobScope, WideInput}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * The zero-dependency JFR surface: query and stage start/end events, runtime columnar fallbacks,
 * and spill writes, read back with `jdk.jfr.Recording`. Event names and fields are the contract;
 * recording nothing allocates no event.
 */
class TestJfrEvents
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach
    with ConfLifecycleNoClear:

  private val allEvents = Vector(
    "scarlet.QueryStart",
    "scarlet.QueryEnd",
    "scarlet.StageStart",
    "scarlet.StageEnd",
    "scarlet.Fallback",
    "scarlet.SpillWrite",
  )

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  "a query" should "emit query and stage start and end events with fields" in {
    val source = DatasetPlans.fromIterable(Seq(3, 1, 2, 1), 2)
    val (result, events) = recorded() {
      source.sortBy(identity).collect().toSeq
    }
    result shouldBe Seq(1, 1, 2, 3)

    val queryStarts = named(events, "scarlet.QueryStart")
    val queryEnds = named(events, "scarlet.QueryEnd")
    queryStarts should have size 1
    queryEnds should have size 1
    val start = one(events, "scarlet.QueryStart")
    val end = one(events, "scarlet.QueryEnd")
    start.getString("queryId").nonEmpty shouldBe true
    start.getLong("jobId") should be > 0L
    end.getString("queryId") shouldBe start.getString("queryId")
    end.getLong("jobId") shouldBe start.getLong("jobId")
    end.getString("outcome") shouldBe "success"
    end.getLong("durationNanos") should be >= 0L
    end.getInt("fallbackCount") shouldBe 0

    val stageStarts = named(events, "scarlet.StageStart")
    val stageEnds = named(events, "scarlet.StageEnd")
    stageStarts.nonEmpty shouldBe true
    stageEnds should have size stageStarts.size
    stageStarts.map(_.getInt("stageId")).toSet shouldBe stageEnds.map(_.getInt("stageId")).toSet
    stageStarts.exists(_.getBoolean("shuffle")) shouldBe true
    stageEnds.foreach { event =>
      event.getString("queryId") shouldBe end.getString("queryId")
      event.getInt("stageId") should be >= 0
      event.getString("operation").nonEmpty shouldBe true
      event.getInt("inputPartitions") should be >= 0
      event.getInt("outputPartitions") should be >= 0
      event.getString("outcome") shouldBe "success"
      event.getLong("durationNanos") should be >= 0L
    }
  }

  "JFR query events" should "record a positive duration when enabled and emit nothing when disabled" in {
    val (_, events) = recorded(Seq("scarlet.QueryStart", "scarlet.QueryEnd")) {
      QueryContext.run(QueryContext.compatibility)(_ =>
        java.util.concurrent.locks.LockSupport.parkNanos(2_000_000L),
      )
    }
    named(events, "scarlet.QueryStart") should have size 1
    named(events, "scarlet.QueryEnd") should have size 1
    val end = one(events, "scarlet.QueryEnd")
    end.getLong("durationNanos") should be > 0L
    end.getString("outcome") shouldBe "success"
    named(events, "scarlet.StageStart") shouldBe empty
    named(events, "scarlet.StageEnd") shouldBe empty

    val (_, endOnly) = recorded(Seq("scarlet.QueryEnd")) {
      QueryContext.run(QueryContext.compatibility)(_ =>
        java.util.concurrent.locks.LockSupport.parkNanos(1_000_000L),
      )
    }
    named(endOnly, "scarlet.QueryStart") shouldBe empty
    one(endOnly, "scarlet.QueryEnd").getLong("durationNanos") should be > 0L

    val (_, quiet) = recorded(Seq.empty) {
      QueryContext.run(QueryContext.compatibility)(_ =>
        java.util.concurrent.locks.LockSupport.parkNanos(1_000_000L),
      )
    }
    named(quiet, "scarlet.QueryStart") shouldBe empty
    named(quiet, "scarlet.QueryEnd") shouldBe empty
  }

  "a cancelled query" should "emit a failed query end event" in {
    val token = new CancellationToken
    token.cancel()
    val plan = DatasetPlans.fromIterable(Seq(1, 2, 3), 1).plan
    val options = QueryOptions.default.copy(cancellation = Some(token))
    val (_, events) = recorded() {
      QueryOptions.using(options) {
        val _ = intercept[java.util.concurrent.CancellationException](
          ExecutionService.get.execute(plan),
        )
      }
    }
    val ends = named(events, "scarlet.QueryEnd")
    ends should have size 1
    val end = one(events, "scarlet.QueryEnd")
    end.getString("outcome") shouldBe "failure"
    end.getLong("durationNanos") should be >= 0L
    named(events, "scarlet.QueryStart") should have size 1
  }

  // The scan classifies from the first cell and the kernel then refuses a later string: the
  // runtime fallback the metrics count, now also one JFR event.
  "a runtime columnar refusal" should "emit a fallback event" in {
    assertFallbackEvent()
  }

  @SuppressWarnings(Array("org.wartremover.warts.Any"))
  private def assertFallbackEvent(): Unit =
    val rows = Seq[Any](1, "a", 3)
    val filtered = DatasetPlans.fromIterable(rows, 1).filter((_: Any) => true)
    val (collected, events) = recorded() {
      filtered.collect().toSeq
    }
    collected shouldBe rows
    val fallbacks = named(events, "scarlet.Fallback")
    fallbacks should have size 1
    val fallback = one(events, "scarlet.Fallback")
    val end = one(events, "scarlet.QueryEnd")
    fallback.getString("queryId") shouldBe end.getString("queryId")
    fallback.getString("reason").nonEmpty shouldBe true
    end.getInt("fallbackCount") shouldBe 1

  "a wide group spill" should "emit one spill write event per published file" in {
    val dir = Files.createTempDirectory("scarlet-jfr-group-spill")
    val engine = ScarletEngineAccess(
      EngineConfig.get.copy(
        columnarExecution = true,
        columnarBatchSize = 4,
        threadPoolSize = 2,
        defaultPartitions = 2,
        spillEnabled = true,
        spillBudgetBytes = 1L,
        spillDirectory = dir.toString,
        spillMaxFiles = SpillStore.DefaultMaxFiles,
        spillMaxBytes = SpillStore.DefaultMaxBytes,
        spillFanIn = 8,
      ),
    )
    try
      val grouped = DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 1, 2, 2)),
          WideInput.ints("v", Array(10, 20, 30, 40)),
        ),
        2,
      )
      val wide = Sql.run("select k, sum(v) as s from t group by k", Map("t" -> grouped)) match
        case QueryResult.Rows(rows) => rows
        case QueryResult.Value(Some(value), _) => fail(s"expected rows, got $value")
        case QueryResult.Value(None, _) => fail("expected a scalar value")
      val (measured, events) = recorded() {
        engine.collectMeasured(wide)
      }
      measured.metrics.spillFileCount should be > 0L
      measured.metrics.spillByteCount should be > 0L
      val spills = named(events, "scarlet.SpillWrite")
      spills.nonEmpty shouldBe true
      spills.map(_.getString("queryId")).distinct shouldBe Vector(measured.metrics.queryId)
      spills.foreach { event =>
        event.getString("kind") shouldBe "group"
        event.getLong("bytes") should be > 0L
      }
      spills.size.toLong shouldBe measured.metrics.spillFileCount
      spills.map(_.getLong("bytes")).sum shouldBe measured.metrics.spillByteCount
      one(events, "scarlet.QueryEnd").getString("queryId") shouldBe
        measured.metrics.queryId
    finally
      engine.close()
      deleteDirectory(dir)
  }

  "a wide sort spill" should "emit sort spill write events" in {
    val dir = Files.createTempDirectory("scarlet-jfr-sort-spill")
    val engine = ScarletEngineAccess(
      EngineConfig.get.copy(
        columnarExecution = false,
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
    try
      val numbers = DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 0, 1, 0, 2, 2)),
          WideInput.ints("q", Array(10, 11, 12, 13, 14, 15)),
        ),
        4,
      )
      val sorted = numbers.sortColumn(0, descending = false)
      val (measured, events) = recorded() {
        engine.collectMeasured(sorted)
      }
      measured.result.toSeq.map(_.cells.lift(1)) shouldBe
        Seq(
          Some(Cell.Int32(11)),
          Some(Cell.Int32(13)),
          Some(Cell.Int32(10)),
          Some(Cell.Int32(12)),
          Some(Cell.Int32(14)),
          Some(Cell.Int32(15)),
        )
      measured.metrics.spillFileCount should be > 0L
      val spills = named(events, "scarlet.SpillWrite")
      spills.nonEmpty shouldBe true
      spills.map(_.getString("queryId")).distinct shouldBe Vector(measured.metrics.queryId)
      spills.foreach { event =>
        event.getString("kind") shouldBe "sort"
        event.getLong("bytes") should be > 0L
      }
      spills.size.toLong shouldBe measured.metrics.spillFileCount
      spills.map(_.getLong("bytes")).sum shouldBe measured.metrics.spillByteCount
    finally
      engine.close()
      deleteDirectory(dir)
  }

  "a columnar spill write" should "emit one spill event for the published file" in {
    val dir = Files.createTempDirectory("scarlet-jfr-columnar-spill")
    try
      val (bytes, events) = recorded() {
        JobScope.using(77L) {
          SpillStore.withSpill(dir, SpillStore.DefaultMaxFiles, SpillStore.DefaultMaxBytes) {
            store =>
              val column = Int32Column(Seq(1, 2, 3, 4))
              val batch = new ColumnBatch(Vector(LogicalType.Int32), Vector(column), column.length)
              val file = store.write(Vector(batch))
              val size = Files.size(file.location)
              file.delete()
              size
          }
        }
      }
      val spills = named(events, "scarlet.SpillWrite")
      spills should have size 1
      val event = one(events, "scarlet.SpillWrite")
      event.getString("queryId") shouldBe "77"
      event.getString("kind") shouldBe "columnar"
      event.getLong("bytes") shouldBe bytes
      bytes should be > 0L
    finally deleteDirectory(dir)
  }

  "a recording with no Scarlet events enabled" should "capture none" in {
    val (_, events) = recorded(Seq.empty) {
      val _ = DatasetPlans.fromIterable(Seq(1, 2, 3), 1).map(_ + 1).collect()
    }
    named(events, "scarlet.QueryStart") shouldBe empty
    named(events, "scarlet.StageStart") shouldBe empty
  }

  private def recorded[A](
      enabled: Seq[String] = allEvents,
  )(body: => A): (A, Vector[RecordedEvent]) =
    val recording = new Recording()
    allEvents.filterNot(enabled.contains).foreach(recording.disable)
    enabled.foreach(recording.enable)
    recording.start()
    val result =
      try body
      finally recording.stop()
    val file = Files.createTempFile("scarlet-jfr-", ".jfr")
    try
      recording.dump(file)
      val events = RecordingFile.readAllEvents(file).asScala.toVector
      (result, events)
    finally
      Files.deleteIfExists(file)
      recording.close()

  private def named(events: Vector[RecordedEvent], name: String): Vector[RecordedEvent] =
    events.filter(_.getEventType.getName == name)

  private def one(events: Vector[RecordedEvent], name: String): RecordedEvent =
    named(events, name).headOption.getOrElse(fail(s"missing $name event"))

  private def deleteDirectory(dir: Path): Unit =
    if Files.exists(dir) then
      val stream = Files.list(dir)
      try stream.iterator.asScala.foreach(path => Files.deleteIfExists(path))
      finally stream.close()
      Files.deleteIfExists(dir)
    ()
