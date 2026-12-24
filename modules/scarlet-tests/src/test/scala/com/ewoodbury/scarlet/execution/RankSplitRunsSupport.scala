package com.ewoodbury.scarlet.execution

import org.scalatest.{BeforeAndAfterEach, Suite}

import com.ewoodbury.scarlet.columnar.internal.{ColumnBatch, ColumnMetrics, NoOpSink}
import com.ewoodbury.scarlet.core.Plan
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/**
 * Shared lifecycle and compare helpers for the int and long RankSplit run suites, on top of
 * [[RankSplitSpillSupport]]. Each suite supplies its own run counters and the typed image of a
 * batch column; the spill directory, the budget conf, and the in-memory take helpers stay in the
 * spill support. The long suite resets both run objects: its int counters stay at zero, which its
 * tests assert.
 */
trait RankSplitRunsSupport[V] extends RankSplitSpillSupport with BeforeAndAfterEach:
  this: Suite =>

  protected val originalConf = EngineConfig.get

  /** Resets this suite's spill-run counters. */
  protected def resetRuns(): Unit

  /** Files this suite's spill runs wrote; zero proves that nothing spilled. */
  protected def runsWritten: () => Long

  /** The typed image of one batch column: its values and validity bits. */
  protected def columnImage(batch: ColumnBatch, ordinal: Int): (Seq[V], Seq[Boolean])

  /** The lowered sort's output batches. */
  protected def sortedParts(plan: Plan[?]): Vector[ColumnBatch]

  override def afterEach(): Unit =
    ScarletRuntime.get.shuffle.clear()
    EngineConfig.set(originalConf)
    resetRuns()
    ColumnMetrics.restore(NoOpSink)
    ()

  protected def confAt(budget: Long, enabled: Boolean): EngineConfig =
    confAt(originalConf, budget, enabled)

  protected def withMemoryTake[P](plan: Plan[P], count: Int): Seq[P] =
    withMemoryTake(plan, count, () => resetRuns(), runsWritten)

  protected def withMemory[P](plan: Plan[P], shufflePartitions: Int): Vector[ColumnBatch] =
    val saved = EngineConfig.get
    try
      EngineConfig.set(
        saved.copy(
          columnarExecution = true,
          spillEnabled = false,
          defaultPartitions = shufflePartitions,
          threadPoolSize = 1,
        ),
      )
      sortedParts(plan)
    finally EngineConfig.set(saved)

  protected def identical(actual: Vector[ColumnBatch], expected: Vector[ColumnBatch]): Unit =
    actual.length shouldBe expected.length
    actual.zip(expected).foreach { (left, right) =>
      left.length shouldBe right.length
      left.schema shouldBe right.schema
      columnImage(left, 0) shouldBe columnImage(right, 0)
      columnImage(left, 1) shouldBe columnImage(right, 1)
    }
