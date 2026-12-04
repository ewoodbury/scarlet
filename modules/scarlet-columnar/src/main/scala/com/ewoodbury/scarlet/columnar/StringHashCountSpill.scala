package com.ewoodbury.scarlet.columnar

import com.ewoodbury.scarlet.core.ScarletConf

/**
 * Spills one post-exchange string `countByKey` bucket that does not fit in its budget.
 *
 * Estimate: [[StringHashCount.inputRowBytes]] (dictionary code plus UTF-8 bytes, not the source
 * value column). An empty bucket estimates zero, so a dictionary is not charged when the row count
 * is zero. Split: [[HashExchange.partitionAllUtf8]]. [[ColumnBatches.concat]] remaps unlike
 * dictionaries before [[StringHashCount.addCounts]] compares codes. Shared spill, null-key, and
 * refusal policy: `docs/SPILL-AND-NULLS.md`.
 */

private[scarlet] object StringHashCountSpill:

  private val core = HashCountSpillCore(
    bucket =>
      StringHashCount.inputRowBytes(
        bucket.length.toLong,
        StringHashCount.dictionaryEntries(bucket).toLong,
        StringHashCount.dictionaryBytes(bucket),
      ),
    StringHashCount.addCounts,
    (bucket, parts, parallelism) =>
      HashExchange.partitionAllUtf8(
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
