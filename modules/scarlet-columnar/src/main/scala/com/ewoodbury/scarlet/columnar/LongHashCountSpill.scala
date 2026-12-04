package com.ewoodbury.scarlet.columnar

import com.ewoodbury.scarlet.core.ScarletConf

/**
 * Spills one post-exchange long `countByKey` bucket that does not fit in its budget.
 *
 * Estimate: [[LongHashCount.inputRowBytes]] (8-byte keys, not [[HashCount.inputRowBytes]]). Split:
 * [[HashExchange.partitionAllInt64]]. Shared spill, null-key, and refusal policy:
 * `docs/SPILL-AND-NULLS.md`.
 */

private[scarlet] object LongHashCountSpill:

  private val core = HashCountSpillCore(
    bucket => LongHashCount.inputRowBytes(bucket.length.toLong),
    LongHashCount.addCounts,
    (bucket, parts, parallelism) =>
      HashExchange.partitionAllInt64(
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
