package com.ewoodbury.scarlet.columnar

import com.ewoodbury.scarlet.core.ScarletConf

/**
 * Spills one post-exchange `reduceByKey` bucket of `(Long, Long)` pairs that does not fit in its
 * budget.
 *
 * Estimate: [[retainedBytes]] for [[LongHashReduce.int64]]. Split:
 * [[HashExchange.partitionAllInt64]]. An empty spill split is refused. Shared spill, null-key, and
 * refusal policy: `docs/SPILL-AND-NULLS.md`.
 */

private[scarlet] object LongHashReduceSpill:

  /** Message of the exception thrown when a test asks the next spill merge to fail. */
  private[scarlet] val MergeFailed: String = BucketSpillCore.MergeFailed

  private val core = new BucketSpillCore

  /**
   * Estimated retained bytes of the open reduce table for `rows` bucket rows.
   *
   * `rows * (8 + 8 + 1)` is the key, the `Int64` value, and one validity byte per row. Validity is
   * stored in bits; charging a byte rounds it up and covers both bitmaps. The slot allowance is
   * [[ColumnHash.tableSize]] slots, each charged `8 + 8 + 1 + 4` for the key, the value, the
   * occupancy state byte, and the slot index. There is no separate seen byte. An empty bucket is
   * `0`: the in-memory reduce returns before it builds a table.
   */
  private[scarlet] def retainedBytes(rows: Int): Long =
    if (rows <= 0) then 0L
    else
      val rowBytes = rows.toLong * (8L + 8L + 1L)
      val slots = ColumnHash.tableSize(rows).toLong
      val slotBytes = slots * (8L + 8L + 1L + 4L)
      rowBytes + slotBytes

  /** True when spill is on and this bucket's estimate is strictly above the budget. */
  private[scarlet] def exceeds(bucket: ColumnBatch, conf: ScarletConf): Boolean =
    conf.spillEnabled && retainedBytes(bucket.length) > conf.spillBudgetBytes

  /**
   * Reduces one exchanged bucket. Over budget, spills it and returns the merged partial. The
   * caller reduces buckets one at a time, so this store is closed before the next bucket starts.
   */
  private[scarlet] def finish(
      bucket: ColumnBatch,
      parallelism: Int,
      batchSize: Int,
      conf: ScarletConf,
      op: LongHashReduce.LongBinOp,
  ): ColumnBatch =
    if (exceeds(bucket, conf)) then
      core.spill(
        bucket,
        parallelism,
        batchSize,
        conf,
        retainedBytes(bucket.length),
        (input, parts, workers) =>
          HashExchange.partitionAllInt64(
            Vector(input),
            keyOrdinal = 0,
            numPartitions = parts,
            parallelism = workers,
          ),
        morsel => LongHashReduce.int64(morsel, keyOrdinal = 0, valueOrdinal = 1, op),
        partials =>
          LongHashReduce.int64(
            ColumnBatches.concat(partials),
            keyOrdinal = 0,
            valueOrdinal = 1,
            op,
          ),
        () => throw new IllegalStateException("spill produced no morsels for a non-empty bucket"),
      )
    else LongHashReduce.int64(bucket, keyOrdinal = 0, valueOrdinal = 1, op)

  /** Spill files published since the last [[resetForTest]]. */
  private[scarlet] def filesWrittenForTest: Long = core.filesWrittenForTest

  /** Directory of the store most recently opened, or empty when none has been. */
  private[scarlet] def lastDirectoryForTest: String = core.lastDirectoryForTest

  /** The next spill merge throws after it has folded its first partial and before it returns. */
  private[scarlet] def armMergeFailure(): Unit = core.armMergeFailure()

  /** Clears the file counter, the recorded directory, and an armed merge failure. */
  private[scarlet] def resetForTest(): Unit = core.resetForTest()
