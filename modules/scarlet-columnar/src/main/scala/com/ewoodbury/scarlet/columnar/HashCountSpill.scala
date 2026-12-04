package com.ewoodbury.scarlet.columnar

import com.ewoodbury.scarlet.core.ScarletConf

/**
 * Spills one post-exchange int `countByKey` bucket that does not fit in its budget.
 *
 * Estimate: [[HashCount.inputRowBytes]] for [[HashCount.addCounts]] (charges each row as its own
 * key; the overestimate is intentional). Split: [[HashExchange.partitionAll]]. Shared spill,
 * null-key, and refusal policy: `docs/SPILL-AND-NULLS.md`.
 */

private[scarlet] object HashCountSpill:

  private val core = HashCountSpillCore(
    bucket => HashCount.inputRowBytes(bucket.length.toLong),
    HashCount.addCounts,
    (bucket, parts, parallelism) =>
      HashExchange.partitionAll(
        Vector(bucket),
        keyOrdinal = 0,
        numPartitions = parts,
        parallelism = parallelism,
      ),
  )

  private[scarlet] def exceeds(bucket: ColumnBatch, conf: ScarletConf): Boolean =
    core.exceeds(bucket, conf)

  private[scarlet] def finish(
      bucket: ColumnBatch,
      parallelism: Int,
      batchSize: Int,
      conf: ScarletConf,
  ): ColumnBatch =
    core.finish(bucket, parallelism, batchSize, conf)

  private[scarlet] def filesWrittenForTest: Long = core.filesWrittenForTest

  private[scarlet] def lastDirectoryForTest: String = core.lastDirectoryForTest

  private[scarlet] def resetForTest(): Unit = core.resetForTest()
