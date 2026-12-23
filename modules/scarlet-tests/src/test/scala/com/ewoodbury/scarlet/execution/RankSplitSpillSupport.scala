package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Path}

import org.scalatest.Assertions
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.columnar.internal.SpillStore
import com.ewoodbury.scarlet.core.Plan
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/** Shared spill directory and collect helpers for the int and long RankSplit run suites. */
trait RankSplitSpillSupport extends Assertions with Matchers:

  protected def collect[A](collection: Dataset[A]): Seq[A] =
    ScarletRuntime.get.shuffle.clear()
    collection.collect().toSeq

  protected def rowCollect[A](collection: Dataset[A]): Seq[A] =
    val saved = EngineConfig.get
    try
      EngineConfig.set(saved.copy(columnarExecution = false))
      ScarletRuntime.get.shuffle.clear()
      collection.collect().toSeq
    finally
      EngineConfig.set(saved)
      ScarletRuntime.get.shuffle.clear()

  protected def withMemoryTake[A](
      plan: Plan[A],
      count: Int,
      reset: () => Unit,
      filesWritten: () => Long,
  ): Seq[A] =
    val saved = EngineConfig.get
    try
      EngineConfig.set(saved.copy(spillEnabled = false))
      reset()
      val taken = TypedActs.tryTake(plan, count).getOrElse(fail("missing in-memory prefix"))
      filesWritten() shouldBe 0L
      taken
    finally
      reset()
      EngineConfig.set(saved)

  protected def confAt(original: EngineConfig, budget: Long, enabled: Boolean): EngineConfig =
    original.copy(spillEnabled = enabled, spillBudgetBytes = budget)

  protected def withSpillConf(
      original: EngineConfig,
      prefix: String,
      reset: () => Unit,
      budget: Long,
      batchSize: Int = 8,
      fanIn: Int = 8,
      enabled: Boolean = true,
      shufflePartitions: Int = 4,
      maxFiles: Int = SpillStore.DefaultMaxFiles,
      after: () => Unit,
  )(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory(prefix)
    reset()
    EngineConfig.set(
      original.copy(
        columnarExecution = true,
        columnarBatchSize = batchSize,
        defaultPartitions = shufflePartitions,
        threadPoolSize = 1,
        spillEnabled = enabled,
        spillBudgetBytes = budget,
        spillDirectory = dir.toString,
        spillMaxFiles = maxFiles,
        spillMaxBytes = SpillStore.DefaultMaxBytes,
        spillFanIn = fanIn,
      ),
    )
    try body(dir)
    finally
      EngineConfig.set(original)
      after()
      deleteTree(dir)

  protected def deleteTree(dir: Path): Unit =
    SpillStore.listForTest(dir).foreach { path =>
      val _ = Files.deleteIfExists(path)
    }
    val _ = Files.deleteIfExists(dir)
