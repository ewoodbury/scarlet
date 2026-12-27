package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.internal.EngineConfig

/**
 * Post-exchange `countByKey` spill shell. The caller supplies the byte estimate, the count kernel,
 * and the split, so the inner loops do not box keys. An int or long estimate reads the row count.
 * A string estimate also reads that bucket's dictionary.
 */
private[scarlet] final class HashCountSpillCore(
    estimate: ColumnBatch => Long,
    addCounts: ColumnBatch => ColumnBatch,
    partitionAll: (ColumnBatch, Int, Int) => Vector[ColumnBatch],
) extends SpillShell:

  def exceeds(bucket: ColumnBatch, conf: EngineConfig): Boolean =
    conf.spillEnabled && estimate(bucket) > conf.spillBudgetBytes

  def finish(
      bucket: ColumnBatch,
      parallelism: Int,
      batchSize: Int,
      conf: EngineConfig,
  ): ColumnBatch =
    if (exceeds(bucket, conf)) then spill(bucket, parallelism, batchSize, conf)
    else addCounts(bucket)

  private def spill(
      bucket: ColumnBatch,
      parallelism: Int,
      batchSize: Int,
      conf: EngineConfig,
  ): ColumnBatch =
    super.spill(
      bucket,
      parallelism,
      batchSize,
      conf,
      estimate(bucket),
      partitionAll,
      addCounts,
      (running, partial) => addCounts(ColumnBatches.concat(Vector(running, partial))),
      () => throw new IllegalStateException("spill produced no morsels for a non-empty bucket"),
    )
