package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Path}

import org.scalatest.Assertions
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.columnar.SpillStore
import com.ewoodbury.scarlet.core.{Plan, ScarletConf}
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/** Shared spill directory and collect helpers for the int and long RankSplit run suites. */
trait RankSplitSpillSupport extends Assertions with Matchers:

  protected def collect[A](collection: DistCollection[A]): Seq[A] =
    ScarletRuntime.get.shuffle.clear()
    collection.collect().toSeq

  protected def rowCollect[A](collection: DistCollection[A]): Seq[A] =
    val saved = ScarletConf.get
    try
      ScarletConf.set(saved.copy(columnarExecution = false))
      ScarletRuntime.get.shuffle.clear()
      collection.collect().toSeq
    finally
      ScarletConf.set(saved)
      ScarletRuntime.get.shuffle.clear()

  protected def withMemoryTake[A](
      plan: Plan[A],
      count: Int,
      reset: () => Unit,
      filesWritten: () => Long,
  ): Seq[A] =
    val saved = ScarletConf.get
    try
      ScarletConf.set(saved.copy(spillEnabled = false))
      reset()
      val taken = ColumnarPlanner.tryTake(plan, count).getOrElse(fail("missing in-memory prefix"))
      filesWritten() shouldBe 0L
      taken
    finally
      reset()
      ScarletConf.set(saved)

  protected def confAt(original: ScarletConf, budget: Long, enabled: Boolean): ScarletConf =
    original.copy(spillEnabled = enabled, spillBudgetBytes = budget)

  protected def withSpillConf(
      original: ScarletConf,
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
    ScarletConf.set(
      original.copy(
        columnarExecution = true,
        columnarBatchSize = batchSize,
        defaultShufflePartitions = shufflePartitions,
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
      ScarletConf.set(original)
      after()
      deleteTree(dir)

  protected def deleteTree(dir: Path): Unit =
    SpillStore.listForTest(dir).foreach { path =>
      val _ = Files.deleteIfExists(path)
    }
    val _ = Files.deleteIfExists(dir)
