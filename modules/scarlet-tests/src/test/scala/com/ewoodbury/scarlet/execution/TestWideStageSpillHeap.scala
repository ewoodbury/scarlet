package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Path}

import scala.jdk.CollectionConverters.*

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.columnar.{ColumnMetrics, CountingSink, SpillStore}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.runtime.local.LocalShuffleService

/**
 * Bounded-heap proof for Option B wide group and wide sort spill. Gated to `make test-spill`
 * (`-Dscarlet.spill.heap=true` on a 128 MB forked JVM). Unique string payloads are sized so a
 * no-spill fold or gather would not fit; spill-on must pass. A companion spill-off OOM check is
 * not included: in the same forked JVM an OOM would abort the whole recipe
 * (`-XX:+ExitOnOutOfMemoryError`) and is not reliable in CI.
 */
class TestWideStageSpillHeap extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private val originalConf = ScarletConf.get
  private val groupRows: Int = 120000
  private val sortRows: Int = 120000
  private val payloadWidth: Int = 160

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  override def afterEach(): Unit =
    ScarletConf.set(originalConf)
    ()

  "a wide group of repeated keys with string payloads" should
    "pass under a 128 MB heap with spill on" in {
      onlyOnSpillHeap()
      withConf(enabled = true, budget = 2L * 1024L * 1024L, shufflePartitions = 1) { dir =>
        val planned = groupSource(groupRows).groupColumns(0, 1)
        checksum(planned, WideGroupRows.partitions(groupOp(planned)))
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
      checksum(planned, WideOrderRows.sort(sortOp(planned)))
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

  private def checksum(
      planned: DistCollection[WideRow],
      oracleParts: Seq[Partition[WideRow]],
  ): Unit =
    val staged = ExecutionService.get.executePartitions(planned.plan)
    val stagedSum = PlanParity.checksumCells(cellsInOrder(staged), ordered = true)
    val oracleSum = PlanParity.checksumCells(cellsInOrder(oracleParts), ordered = true)
    stagedSum shouldBe oracleSum

  private def cellsInOrder(parts: Seq[Partition[WideRow]]): Seq[Vector[Cell]] =
    parts.iterator.flatMap(_.data.iterator).map(_.cells).toSeq

  private def groupOp(planned: DistCollection[WideRow]): Plan.WideGroupOp =
    planned.plan match
      case op: Plan.WideGroupOp => op
      case other => fail(s"expected WideGroupOp, found $other")

  private def sortOp(planned: DistCollection[WideRow]): Plan.WideSortOp =
    planned.plan match
      case op: Plan.WideSortOp => op
      case other => fail(s"expected WideSortOp, found $other")

  private def storedCount: Int =
    ScarletRuntime.get.shuffle match
      case local: LocalShuffleService => local.storedCount
      case _ => fail("expected LocalShuffleService")

  private def withConf(enabled: Boolean, budget: Long, shufflePartitions: Int)(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-wide-stage-spill-heap")
    ScarletConf.set(
      originalConf.copy(
        columnarExecution = false,
        columnarBatchSize = 1024,
        threadPoolSize = 2,
        defaultShufflePartitions = shufflePartitions,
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
      ScarletConf.set(originalConf)
      listed(dir).foreach { path =>
        val _ = Files.deleteIfExists(path)
      }
      val _ = Files.deleteIfExists(dir)

  private def listed(dir: Path): Vector[Path] =
    if !Files.exists(dir) || !Files.isDirectory(dir) then Vector.empty[Path]
    else
      val stream = Files.list(dir)
      try stream.iterator.asScala.toVector
      finally stream.close()

  private def groupSource(rows: Int): DistCollection[WideRow] =
    val keys = Array.tabulate(rows)(i => i % 97)
    val values = Array.tabulate(rows)(i => i)
    val payload = Array.tabulate(rows)(i => payloadOf(i))
    DistCollection.ofColumns(
      Vector(
        WideInput.ints("k", keys),
        WideInput.ints("q", values),
        WideInput.strings("p", payload),
      ),
      4,
    )

  private def sortSource(rows: Int): DistCollection[WideRow] =
    val keys = Array.tabulate(rows)(i => Integer.rotateLeft(i * 1103515245, 7))
    val payload = Array.tabulate(rows)(i => payloadOf(i))
    DistCollection.ofColumns(
      Vector(WideInput.ints("k", keys), WideInput.strings("p", payload)),
      4,
    )

  private def payloadOf(i: Int): String =
    val prefix = Integer.toHexString(i)
    prefix + ("x" * (payloadWidth - prefix.length).max(0))
