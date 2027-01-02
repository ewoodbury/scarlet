package com.ewoodbury.scarlet.execution

import java.nio.file.Files
import java.util.concurrent.{
  CancellationException,
  CopyOnWriteArrayList,
  TimeUnit,
  TimeoutException,
}
import java.util.logging.{Handler, Level, LogRecord, Logger}

import scala.concurrent.duration.FiniteDuration
import scala.jdk.CollectionConverters.*

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.columnar.internal.{ColumnMetrics, CountingSink, SpillStore}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, ExecutionService, WideInput}

/**
 * The execution service's log lines, captured with a JUL `Handler` on the service
 * logger: the row fallback when the columnar lowering declines (DEBUG), a query failing by
 * cancellation or timeout (INFO), and a query publishing spill files (INFO). The asserted
 * strings are the logged messages.
 */
class TestQueryLogging
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach
    with ConfLifecycle:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  private val serviceName = "com.ewoodbury.scarlet.execution.DefaultExecutionService"

  "the row fallback" should "log one DEBUG line with the job id and the plan node" in {
    // A null pair is a ColumnarFallback: flatMap's decode declines and the plan runs on rows.
    val plan = DatasetPlans
      .fromIterable(Seq(Option((1, 2)), None), 2)
      .flatMap {
        case Some((key, value)) => Seq((key, value))
        case None => Seq.empty[(Int, Int)]
      }
      .plan
    val lines = logged(serviceName) {
      val _ = ExecutionService.get.execute(plan)
    }
    lines.count(_.contains("row fallback")) shouldBe 1
    lines.exists { line =>
      line.contains("query job=") && line.contains("node=FlatMapOp")
    } shouldBe true
  }

  "a cancelled query" should "log one INFO line" in {
    val token = new CancellationToken
    token.cancel()
    val options = QueryOptions.default.copy(cancellation = Some(token))
    val plan = DatasetPlans.fromIterable(Seq(1, 2, 3), 1).plan
    val lines = logged(serviceName) {
      QueryOptions.using(options) {
        val _ = intercept[CancellationException](ExecutionService.get.execute(plan))
      }
    }
    lines.count(_.contains("failed by cancellation")) shouldBe 1
  }

  "a timed-out query" should "log one INFO line" in {
    val token = new CancellationToken
    val _ = token.fireTimeout(FiniteDuration(50L, TimeUnit.MILLISECONDS))
    val options = QueryOptions.default.copy(cancellation = Some(token))
    val plan = DatasetPlans.fromIterable(Seq(1, 2, 3), 1).plan
    val lines = logged(serviceName) {
      QueryOptions.using(options) {
        val _ = intercept[TimeoutException](ExecutionService.get.execute(plan))
      }
    }
    lines.count(_.contains("failed by timeout")) shouldBe 1
  }

  "a query that published spill files" should "log one INFO line with the count and bytes" in {
    val dir = Files.createTempDirectory("scarlet-logging-spill")
    try
      EngineConfig.set(
        originalConf.copy(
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
      val numbers: Dataset[Row] = DatasetPlans.ofColumns(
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
      val planned = numbers.groupColumns(0, 1)
      val lines = logged(serviceName) {
        ColumnMetrics.withSink(new CountingSink) {
          val _ = ExecutionService.get.executePartitions(planned.plan)
        }
      }
      lines.count(_.contains("published")) shouldBe 1
      lines.exists { line =>
        line.contains("spill file(s)") && line.contains("byte(s)") && line.contains("query job=")
      } shouldBe true
    finally
      SpillStore.listForTest(dir).foreach(path => Files.deleteIfExists(path))
      val _ = Files.deleteIfExists(dir)
  }

  "a query that published spill files without an installed counting sink" should "still log one INFO line with the count and bytes" in {
    val dir = Files.createTempDirectory("scarlet-logging-spill")
    try
      EngineConfig.set(
        originalConf.copy(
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
      val numbers: Dataset[Row] = DatasetPlans.ofColumns(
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
      val planned = numbers.groupColumns(0, 1)
      // The default process-wide sink is a no-op; the action binds its own job counting sink.
      val lines = logged(serviceName) {
        val _ = ExecutionService.get.executePartitions(planned.plan)
      }
      lines.count(_.contains("published")) shouldBe 1
      lines.exists { line =>
        line.contains("spill file(s)") && line.contains("byte(s)") && line.contains("query job=")
      } shouldBe true
    finally
      SpillStore.listForTest(dir).foreach(path => Files.deleteIfExists(path))
      val _ = Files.deleteIfExists(dir)
  }

  /** The messages logged on `loggerName` while `body` runs, in record order. */
  private def logged(loggerName: String)(body: => Unit): Vector[String] =
    val logger = Logger.getLogger(loggerName)
    val previousLevel = logger.getLevel
    logger.setLevel(Level.ALL)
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
      logger.setLevel(previousLevel)
      handler.close()
