package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Path}

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.columnar.internal.{ColumnMetrics, CountingSink, SpillStore}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}

/**
 * Bounded-heap proof for wide group and wide sort spill on the [[Executor]] path. Gated to
 * `make test-spill` (`-Dscarlet.spill.heap=true` on a 128 MB forked JVM). Unique string payloads
 * are sized so a no-spill fold or gather would not fit; spill-on must pass. A companion spill-off
 * OOM check is not included: in the same forked JVM an OOM would abort the whole recipe
 * (`-XX:+ExitOnOutOfMemoryError`) and is not reliable in CI.
 */
class TestWideStageSpillHeap
    extends AnyFlatSpec
    with Matchers
    with WideStageSupport
    with BeforeAndAfterEach
    with ConfLifecycleNoClear:

  private val groupRows: Int = 120000
  private val sortRows: Int = 120000
  private val payloadWidth: Int = 160

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  "a wide group of as many keys as rows with string payloads" should
    "pass under a 128 MB heap with spill on" in {
      onlyOnSpillHeap()
      withConf(enabled = true, budget = 1L * 1024L * 1024L, shufflePartitions = 1) { dir =>
        val planned = groupSource(groupRows).groupColumns(1, 0)
        checksum(planned, WideGroupRows.partitions(planned.plan), ordered = false)
        ColumnMetrics.spillFileCount should be > 0L
        ColumnMetrics.spillByteCount should be > 0L
        info(
          s"wide-group-heap rows=$groupRows payload=$payloadWidth files=${ColumnMetrics.spillFileCount} bytes=${ColumnMetrics.spillByteCount}",
        )
        listed(dir).isEmpty shouldBe true
        storedCount shouldBe 0
      }
    }

  "a wide sort with string payloads" should "pass under a 128 MB heap with spill on" in {
    onlyOnSpillHeap()
    withConf(enabled = true, budget = 256L * 1024L, shufflePartitions = 4) { dir =>
      val planned = sortSource(sortRows).sortColumn(0, descending = false)
      checksum(planned, WideOrderRows.sort(planned.plan), ordered = true)
      ColumnMetrics.spillFileCount should be > 0L
      ColumnMetrics.spillByteCount should be > 0L
      info(
        s"wide-sort-heap rows=$sortRows payload=$payloadWidth files=${ColumnMetrics.spillFileCount} bytes=${ColumnMetrics.spillByteCount}",
      )
      listed(dir).isEmpty shouldBe true
      storedCount shouldBe 0
    }
  }

  private def onlyOnSpillHeap(): Unit =
    if !sys.props.get("scarlet.spill.heap").contains("true") then
      cancel("gated to make test-spill")

  private def withConf(enabled: Boolean, budget: Long, shufflePartitions: Int)(
      body: Path => Unit,
  ): Unit =
    val dir = Files.createTempDirectory("scarlet-wide-stage-spill-heap")
    EngineConfig.set(
      originalConf.copy(
        columnarExecution = false,
        columnarBatchSize = 1024,
        threadPoolSize = 2,
        defaultPartitions = shufflePartitions,
        spillEnabled = enabled,
        spillBudgetBytes = budget,
        spillDirectory = dir.toString,
        spillMaxFiles = SpillStore.DefaultMaxFiles,
        spillMaxBytes = SpillStore.DefaultMaxBytes,
        spillFanIn = 8,
      ),
    )
    try
      ColumnMetrics.withSink(new CountingSink) {
        body(dir)
      }
    finally
      EngineConfig.set(originalConf)
      listed(dir).foreach { path =>
        val _ = Files.deleteIfExists(path)
      }
      val _ = Files.deleteIfExists(dir)

  private def groupSource(rows: Int): Dataset[Row] =
    val keys = Array.tabulate(rows)(i => i % 97)
    val values = Array.tabulate(rows)(i => i)
    val payload = Array.tabulate(rows)(i => payloadOf(i))
    DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", keys),
        WideInput.ints("q", values),
        WideInput.strings("p", payload),
      ),
      4,
    )

  private def sortSource(rows: Int): Dataset[Row] =
    val keys = Array.tabulate(rows)(i => Integer.rotateLeft(i * 1103515245, 7))
    val payload = Array.tabulate(rows)(i => payloadOf(i))
    DatasetPlans.ofColumns(
      Vector(WideInput.ints("k", keys), WideInput.strings("p", payload)),
      4,
    )

  private def payloadOf(i: Int): String =
    val prefix = Integer.toHexString(i)
    prefix + ("x" * (payloadWidth - prefix.length).max(0))
