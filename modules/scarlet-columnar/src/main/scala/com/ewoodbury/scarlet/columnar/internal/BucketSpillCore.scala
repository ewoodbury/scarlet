package com.ewoodbury.scarlet.columnar.internal

import java.util.concurrent.atomic.AtomicBoolean

import com.ewoodbury.scarlet.core.internal.EngineConfig

/**
 * Post-exchange spill shell for one keyed bucket. The caller supplies the estimate, split,
 * per-morsel kernel, partial merge, and empty-split result. An armed failure merges the running
 * partial alone, then throws, so the full fold never returns a batch.
 */
private[columnar] object BucketSpillCore:

  /** Message of the exception thrown when a test asks the next spill merge to fail. */
  private[scarlet] val MergeFailed: String = "spill merge failed"

private[columnar] final class BucketSpillCore extends SpillShell:

  private val mergeFault = new AtomicBoolean(false)

  def armMergeFailure(): Unit =
    mergeFault.set(true)

  override def resetForTest(): Unit =
    super.resetForTest()
    mergeFault.set(false)

  def spill(
      bucket: ColumnBatch,
      parallelism: Int,
      batchSize: Int,
      conf: EngineConfig,
      estimated: Long,
      partitionAll: (ColumnBatch, Int, Int) => Vector[ColumnBatch],
      reduceOne: ColumnBatch => ColumnBatch,
      merge: Vector[ColumnBatch] => ColumnBatch,
      empty: () => ColumnBatch,
  ): ColumnBatch =
    super.spill(
      bucket,
      parallelism,
      batchSize,
      conf,
      estimated,
      partitionAll,
      reduceOne,
      (running, partial) => fold(running, partial, merge),
      () => empty(),
    )

  private def fold(
      running: ColumnBatch,
      partial: ColumnBatch,
      merge: Vector[ColumnBatch] => ColumnBatch,
  ): ColumnBatch =
    if (mergeFault.compareAndSet(true, false)) then
      val _ = merge(Vector(running))
      throw new IllegalStateException(BucketSpillCore.MergeFailed)
    else merge(Vector(running, partial))
