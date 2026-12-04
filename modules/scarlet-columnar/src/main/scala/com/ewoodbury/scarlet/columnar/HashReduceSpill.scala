package com.ewoodbury.scarlet.columnar

import com.ewoodbury.scarlet.core.ScarletConf

/**
 * Spills one post-exchange `reduceByKey` bucket of `(Int, Int)` pairs that does not fit in its
 * budget.
 *
 * Estimate: [[retainedBytes]] for [[HashReduce.int32]] (not a live-set measurement). Split:
 * [[HashExchange.partitionAll]]. An empty spill split reduces the original bucket. Shared spill,
 * null-key, and refusal policy: `docs/SPILL-AND-NULLS.md`.
 */

private[scarlet] object HashReduceSpill:

  /** Thrown when a test asks the next spill merge to fail before it publishes. */
  private[scarlet] val MergeFailed: String = BucketSpillCore.MergeFailed

  private val core = new BucketSpillCore

  /**
   * Estimated retained bytes of the open reduce table for `rows` bucket rows.
   *
   * `rows * (4 + 4 + 1)` is the key, the `Int32` value, and one validity byte per row. Validity is
   * stored in bits; charging a byte rounds it up and covers both bitmaps. The slot allowance is
   * [[ColumnHash.tableSize]] slots, each charged `4 + 4 + 1 + 4` for the key, the value, the
   * occupancy byte, and the slot index. [[HashReduce]]'s table has no seen byte. An empty bucket
   * is `0`: the in-memory reduce returns before it builds a table.
   */
  private[scarlet] def retainedBytes(rows: Int): Long =
    if (rows <= 0) then 0L
    else
      val rowBytes = rows.toLong * (4L + 4L + 1L)
      val slots = ColumnHash.tableSize(rows).toLong
      val slotBytes = slots * (4L + 4L + 1L + 4L)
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
      op: HashReduce.IntBinOp,
  ): ColumnBatch =
    if (exceeds(bucket, conf)) then
      core.spill(
        bucket,
        parallelism,
        batchSize,
        conf,
        retainedBytes(bucket.length),
        (input, parts, workers) =>
          HashExchange.partitionAll(
            Vector(input),
            keyOrdinal = 0,
            numPartitions = parts,
            parallelism = workers,
          ),
        morsel => HashReduce.int32(morsel, keyOrdinal = 0, valueOrdinal = 1, op),
        partials =>
          HashReduce.int32(
            ColumnBatches.concat(partials),
            keyOrdinal = 0,
            valueOrdinal = 1,
            op,
          ),
        () => HashReduce.int32(bucket, keyOrdinal = 0, valueOrdinal = 1, op),
      )
    else HashReduce.int32(bucket, keyOrdinal = 0, valueOrdinal = 1, op)

  /** Spill files published since the last [[resetForTest]]. */
  private[scarlet] def filesWrittenForTest: Long = core.filesWrittenForTest

  /** Directory of the store most recently opened, or empty when none has been. */
  private[scarlet] def lastDirectoryForTest: String = core.lastDirectoryForTest

  /** The next spill merge throws after it has folded its first partial and before it returns. */
  private[scarlet] def armMergeFailure(): Unit = core.armMergeFailure()

  /** Clears the file counter, the recorded directory, and an armed merge failure. */
  private[scarlet] def resetForTest(): Unit = core.resetForTest()
