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
 * Option B wide group and wide sort spill. The miss path (columnar execution off) goes through
 * the stage DAG. Spill off, or a budget the input fits in, writes nothing. Over a tiny budget,
 * with spill on, the group bucket or the sort runs are written through [[SpillStore]], the
 * checksum matches the independent oracles, and job cleanup leaves no files. File and byte counts
 * come from [[ColumnMetrics]] on a [[CountingSink]].
 */
class TestWideStageSpill extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private val originalConf = ScarletConf.get
  private val repeatedRows: Int = 100000

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  override def afterEach(): Unit =
    ScarletConf.set(originalConf)
    ()

  "the default config" should "leave spill off" in {
    ScarletConf().spillEnabled shouldBe false
  }

  "a wide group with spill off" should "match the oracle and write no files" in {
    withConf(enabled = false, budget = 1L) { dir =>
      val planned = numbers.groupColumns(0, 1)
      checksum(planned, WideGroupRows.partitions(groupOp(planned)))
      ColumnMetrics.spillFileCount shouldBe 0L
      listed(dir).isEmpty shouldBe true
      storedCount shouldBe 0
    }
  }

  "a wide group over a tiny budget" should "spill, match the oracle, and release files" in {
    withConf(enabled = true, budget = 64L) { dir =>
      val planned = numbers.groupColumns(0, 1)
      checksum(planned, WideGroupRows.partitions(groupOp(planned)))
      ColumnMetrics.spillFileCount should be > 0L
      listed(dir).isEmpty shouldBe true
      storedCount shouldBe 0
    }
  }

  "an empty wide group with spill on" should "write no files and return an empty result" in {
    withConf(enabled = true, budget = 1L) { dir =>
      val planned = emptySource.groupColumns(0, 1)
      val staged = ExecutionService.get.executePartitions(planned.plan)
      cellsInOrder(staged).isEmpty shouldBe true
      ColumnMetrics.spillFileCount shouldBe 0L
      listed(dir).isEmpty shouldBe true
    }
  }

  "a global wide group over a tiny budget" should "spill and emit one row" in {
    withConf(enabled = true, budget = 64L) { dir =>
      val planned = numbers.groupColumns(Vector.empty, Vector(Measure.Sum(1)))
      checksum(planned, WideGroupRows.partitions(groupOp(planned)))
      ColumnMetrics.spillFileCount should be > 0L
      listed(dir).isEmpty shouldBe true
    }
  }

  "a wide sort with spill off" should "match the oracle and write no files" in {
    withConf(enabled = false, budget = 1L) { dir =>
      val planned = numbers.sortColumn(0, descending = false)
      checksum(planned, WideOrderRows.sort(sortOp(planned)))
      ColumnMetrics.spillFileCount shouldBe 0L
      listed(dir).isEmpty shouldBe true
      storedCount shouldBe 0
    }
  }

  "a wide sort over a tiny budget" should
    "spill runs, keep stable gather order, and match the oracle" in {
      withConf(enabled = true, budget = 64L) { dir =>
        val planned = ties.sortColumn(0, descending = false)
        checksum(planned, WideOrderRows.sort(sortOp(planned)))
        ColumnMetrics.spillFileCount should be > 0L
        listed(dir).isEmpty shouldBe true
        storedCount shouldBe 0
      }
    }

  "a descending wide sort with a null key" should "spill and match the oracle" in {
    withConf(enabled = true, budget = 64L) { dir =>
      val planned = numbers.sortColumn(0, descending = true)
      checksum(planned, WideOrderRows.sort(sortOp(planned)))
      ColumnMetrics.spillFileCount should be > 0L
      listed(dir).isEmpty shouldBe true
    }
  }

  "a wide group of repeated keys over morsel boundaries" should
    "match the oracle with a 1024-row batch" in {
      withConf(enabled = true, budget = 64L * 1024L, batchSize = 1024) { dir =>
        val planned = repeated(repeatedRows).groupColumns(0, 1)
        checksum(planned, WideGroupRows.partitions(groupOp(planned)))
        ColumnMetrics.spillFileCount should be > 0L
        ColumnMetrics.spillByteCount should be > 0L
        listed(dir).isEmpty shouldBe true
        storedCount shouldBe 0
      }
    }

  "a wide group of repeated keys with nulls over morsel boundaries" should
    "match the oracle" in {
      withConf(enabled = true, budget = 64L * 1024L, batchSize = 1024) { dir =>
        val planned = repeatedWithNulls(repeatedRows).groupColumns(0, 1)
        checksum(planned, WideGroupRows.partitions(groupOp(planned)))
        ColumnMetrics.spillFileCount should be > 0L
        listed(dir).isEmpty shouldBe true
      }
    }

  "a wide group of one hot key over budget" should "stream-fold and match the oracle" in {
    withConf(enabled = true, budget = 64L) { dir =>
      val planned = hot(20000).groupColumns(0, 1)
      checksum(planned, WideGroupRows.partitions(groupOp(planned)))
      ColumnMetrics.spillFileCount should be > 0L
      listed(dir).isEmpty shouldBe true
    }
  }

  "a wide group of one unsplittable Distinct hot key" should "refuse with a hot-key error" in {
    withConf(enabled = true, budget = 64L) { _ =>
      val planned = hot(20000).groupColumns(Vector(0), Vector(Measure.Distinct(1)))
      val caught = intercept[Throwable] {
        val _ = ExecutionService.get.executePartitions(planned.plan)
      }
      val refused = findHotKey(caught)
      refused.isDefined shouldBe true
      refused.foreach { error =>
        error.getMessage should include("spill cannot split hot key")
      }
    }
  }

  private def findHotKey(thrown: Throwable): Option[SpillHotKeyException] =
    def loop(current: Throwable, seen: Set[Throwable]): Option[SpillHotKeyException] =
      if seen.contains(current) then None
      else
        current match
          case hot: SpillHotKeyException => Some(hot)
          case other =>
            val next = Option(other.getCause)
            next.flatMap(cause => loop(cause, seen + other))
    loop(thrown, Set.empty)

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

  private def withConf(enabled: Boolean, budget: Long, batchSize: Int = 1024)(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-wide-stage-spill")
    ScarletConf.set(
      originalConf.copy(
        columnarExecution = false,
        columnarBatchSize = batchSize,
        threadPoolSize = 2,
        defaultShufflePartitions = 4,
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

  private def numbers: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(
        WideInput.nullableInts("k", Array(1, 1, 0, 2, 2, 3, -1, 2), Array(true, true, false, true, true, true, true, true)),
        WideInput.ints("q", Array(10, 0, 7, 4, 8, 1, 9, 5)),
      ),
      4,
    )

  private def ties: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(
        WideInput.ints("k", Array(1, 0, 1, 0, 2, 2)),
        WideInput.ints("id", Array(10, 11, 12, 13, 14, 15)),
      ),
      4,
    )

  private def emptySource: DistCollection[WideRow] =
    DistCollection.ofColumns(
      Vector(WideInput.ints("k", Array.empty[Int]), WideInput.ints("q", Array.empty[Int])),
      4,
    )

  private def repeated(rows: Int): DistCollection[WideRow] =
    val keys = Array.tabulate(rows)(i => i % 97)
    val values = Array.tabulate(rows)(i => i)
    DistCollection.ofColumns(
      Vector(WideInput.ints("k", keys), WideInput.ints("q", values)),
      4,
    )

  private def repeatedWithNulls(rows: Int): DistCollection[WideRow] =
    val keys = Array.tabulate(rows)(i => i % 97)
    val present = Array.tabulate(rows)(i => i % 20 != 0)
    val values = Array.tabulate(rows)(i => i)
    DistCollection.ofColumns(
      Vector(WideInput.nullableInts("k", keys, present), WideInput.ints("q", values)),
      4,
    )

  private def hot(rows: Int): DistCollection[WideRow] =
    val keys = Array.fill(rows)(7)
    val values = Array.tabulate(rows)(i => i)
    DistCollection.ofColumns(
      Vector(WideInput.ints("k", keys), WideInput.ints("q", values)),
      4,
    )
