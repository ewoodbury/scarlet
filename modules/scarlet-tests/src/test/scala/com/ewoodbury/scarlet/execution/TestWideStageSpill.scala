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
import com.ewoodbury.scarlet.core.internal.{
  EngineConfig,
  ExecutionService,
  Measure,
  SpillHotKeyException,
  WideInput,
}

/**
 * Wide group and wide sort spill on the [[Executor]] path. The miss path (columnar execution off)
 * encodes the child once and finishes on the same kernels as the hit path. Spill off, or a budget
 * the input fits in, writes nothing. Over a tiny budget, with spill on, the group bucket or the
 * sort runs are written through [[SpillStore]], the checksum matches the independent oracles as a
 * bag for groups and in order for sorts, and job cleanup leaves no files. File and byte counts
 * come from [[ColumnMetrics]] on a [[CountingSink]].
 */
class TestWideStageSpill
    extends AnyFlatSpec
    with Matchers
    with WideStageSupport
    with BeforeAndAfterEach
    with ConfLifecycleNoClear:

  private val repeatedRows: Int = 100000

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  "the default config" should "leave spill on" in { // 1435: spill is on by default
    EngineConfig().spillEnabled shouldBe true
  }

  "a wide group with spill off" should "match the oracle and write no files" in {
    withConf(enabled = false, budget = 1L) { dir =>
      val planned = numbers.groupColumns(0, 1)
      checksum(planned, WideGroupRows.partitions(planned.plan), ordered = false)
      ColumnMetrics.spillFileCount shouldBe 0L
      listed(dir).isEmpty shouldBe true
      storedCount shouldBe 0
    }
  }

  "a wide group over a tiny budget" should "spill, match the oracle, and release files" in {
    withConf(enabled = true, budget = 64L) { dir =>
      val planned = numbers.groupColumns(0, 1)
      checksum(planned, WideGroupRows.partitions(planned.plan), ordered = false)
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
      val planned = numbers.groupColumns(Vector.empty[Int], Vector(Measure.Sum(1)))
      checksum(planned, WideGroupRows.partitions(planned.plan), ordered = false)
      ColumnMetrics.spillFileCount should be > 0L
      listed(dir).isEmpty shouldBe true
    }
  }

  "a wide sort with spill off" should "match the oracle and write no files" in {
    withConf(enabled = false, budget = 1L) { dir =>
      val planned = numbers.sortColumn(0, descending = false)
      checksum(planned, WideOrderRows.sort(planned.plan), ordered = true)
      ColumnMetrics.spillFileCount shouldBe 0L
      listed(dir).isEmpty shouldBe true
      storedCount shouldBe 0
    }
  }

  "a wide sort over a tiny budget" should
    "spill runs, keep stable gather order, and match the oracle" in {
      withConf(enabled = true, budget = 64L) { dir =>
        val planned = ties.sortColumn(0, descending = false)
        checksum(planned, WideOrderRows.sort(planned.plan), ordered = true)
        ColumnMetrics.spillFileCount should be > 0L
        listed(dir).isEmpty shouldBe true
        storedCount shouldBe 0
      }
    }

  "a descending wide sort with a null key" should "spill and match the oracle" in {
    withConf(enabled = true, budget = 64L) { dir =>
      val planned = numbers.sortColumn(0, descending = true)
      checksum(planned, WideOrderRows.sort(planned.plan), ordered = true)
      ColumnMetrics.spillFileCount should be > 0L
      listed(dir).isEmpty shouldBe true
    }
  }

  "a wide sort with a date key and nulls" should "spill and match the oracle" in {
    withConf(enabled = true, budget = 64L) { dir =>
      val planned = dated.sortColumn(0, descending = false)
      checksum(planned, WideOrderRows.sort(planned.plan), ordered = true)
      ColumnMetrics.spillFileCount should be > 0L
      listed(dir).isEmpty shouldBe true
      storedCount shouldBe 0
    }
  }

  "a wide group with a date key over morsel boundaries" should "match the oracle" in {
    withConf(enabled = true, budget = 64L, batchSize = 1024) { dir =>
      val planned = repeatedDates(20000).groupColumns(0, 1)
      checksum(planned, WideGroupRows.partitions(planned.plan), ordered = false)
      ColumnMetrics.spillFileCount should be > 0L
      listed(dir).isEmpty shouldBe true
      storedCount shouldBe 0
    }
  }

  "a wide group of repeated keys over morsel boundaries" should
    "match the oracle with a 1024-row batch" in {
      withConf(enabled = true, budget = 64L * 1024L, batchSize = 1024) { dir =>
        val planned = repeated(repeatedRows).groupColumns(0, 1)
        checksum(planned, WideGroupRows.partitions(planned.plan), ordered = false)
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
        checksum(planned, WideGroupRows.partitions(planned.plan), ordered = false)
        ColumnMetrics.spillFileCount should be > 0L
        listed(dir).isEmpty shouldBe true
      }
    }

  "a wide group of one hot key over budget" should "stream-fold and match the oracle" in {
    withConf(enabled = true, budget = 64L) { dir =>
      val planned = hot(20000).groupColumns(0, 1)
      checksum(planned, WideGroupRows.partitions(planned.plan), ordered = false)
      ColumnMetrics.spillFileCount should be > 0L
      listed(dir).isEmpty shouldBe true
    }
  }

  "a wide group of one unsplittable Distinct hot key" should "refuse with a hot-key error" in {
    withConf(enabled = true, budget = 64L) { _ =>
      // Two distinct counts keep one set for each key. One alone splits on its values.
      val planned =
        hot(20000).groupColumns(Vector(0), Vector(Measure.Distinct(1), Measure.Distinct(1)))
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

  "a wide group of one Distinct hot key" should "split on the counted value and finish" in {
    withConf(enabled = true, budget = 64L * 1024L) { dir =>
      val planned = hot(20000).groupColumns(Vector(0), Vector(Measure.Distinct(1)))
      checksum(planned, WideGroupRows.partitions(planned.plan), ordered = false)
      ColumnMetrics.spillFileCount should be > 0L
      listed(dir).isEmpty shouldBe true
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

  private def withConf(enabled: Boolean, budget: Long, batchSize: Int = 1024)(
      body: Path => Unit,
  ): Unit =
    val dir = Files.createTempDirectory("scarlet-wide-stage-spill")
    EngineConfig.set(
      originalConf.copy(
        columnarExecution = false,
        columnarBatchSize = batchSize,
        threadPoolSize = 2,
        defaultPartitions = 4,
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

  private def numbers: Dataset[Row] =
    DatasetPlans.ofColumns(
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

  private def ties: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array(1, 0, 1, 0, 2, 2)),
        WideInput.ints("id", Array(10, 11, 12, 13, 14, 15)),
      ),
      4,
    )

  private def emptySource: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(WideInput.ints("k", Array.empty[Int]), WideInput.ints("q", Array.empty[Int])),
      4,
    )

  private def repeated(rows: Int): Dataset[Row] =
    val keys = Array.tabulate(rows)(i => i % 97)
    val values = Array.tabulate(rows)(i => i)
    DatasetPlans.ofColumns(
      Vector(WideInput.ints("k", keys), WideInput.ints("q", values)),
      4,
    )

  private def repeatedWithNulls(rows: Int): Dataset[Row] =
    val keys = Array.tabulate(rows)(i => i % 97)
    val present = Array.tabulate(rows)(i => i % 20 != 0)
    val values = Array.tabulate(rows)(i => i)
    DatasetPlans.ofColumns(
      Vector(WideInput.nullableInts("k", keys, present), WideInput.ints("q", values)),
      4,
    )

  private def repeatedDates(rows: Int): Dataset[Row] =
    val keys = Array.tabulate(rows)(i => i % 97)
    val values = Array.tabulate(rows)(i => i)
    DatasetPlans.ofColumns(
      Vector(WideInput.dates("d", keys), WideInput.ints("q", values)),
      4,
    )

  private def dated: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableDates(
          "d",
          Array(19000, 18000, 0, 19500, 17000, 19000, 0, 16000),
          Array(true, true, false, true, true, true, false, true),
        ),
        WideInput.ints("q", Array(10, 0, 7, 4, 8, 1, 9, 5)),
      ),
      4,
    )

  private def hot(rows: Int): Dataset[Row] =
    val keys = Array.fill(rows)(7)
    val values = Array.tabulate(rows)(i => i)
    DatasetPlans.ofColumns(
      Vector(WideInput.ints("k", keys), WideInput.ints("q", values)),
      4,
    )
