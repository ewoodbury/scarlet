package com.ewoodbury.scarlet.columnar.internal
import com.ewoodbury.scarlet.core.internal.EngineConfig

/**
 * Spills one post-exchange grouped-sum bucket that does not fit in its budget.
 *
 * Estimate: [[retainedBytes]] for [[HashAggregate.sumInt64]]. Split:
 * [[HashExchange.partitionAll]]. An empty spill split sums the original bucket. The partial merge
 * is [[HashAggregate.mergeSumPartials]], not another [[HashAggregate.sumInt64]]. Shared spill,
 * null-key, and refusal policy: `docs/SPILL-AND-NULLS.md`.
 */

private[scarlet] object SumSpill:

  /** Thrown when a test asks the next spill merge to fail before it publishes. */
  private[scarlet] val MergeFailed: String = BucketSpillCore.MergeFailed

  private val core = new BucketSpillCore

  /**
   * Estimated retained bytes of the open sum table for `rows` bucket rows.
   *
   * `rows * (4 + 8 + 1)` is the key, the `Int64` value, and one validity byte per row. Validity is
   * stored in bits; charging a byte rounds it up. The slot allowance is [[ColumnHash.tableSize]]
   * slots, each charged `4 + 8 + 1 + 1` for the key, the sum, the occupancy byte, and the seen
   * byte. That is the table a non-empty [[HashAggregate.sumInt64]] allocates. An empty bucket is
   * `0`: the in-memory sum returns before it builds a table.
   */
  private[scarlet] def retainedBytes(rows: Int): Long =
    if (rows <= 0) then 0L
    else
      val rowBytes = rows.toLong * (4L + 8L + 1L)
      val slots = ColumnHash.tableSize(rows).toLong
      val slotBytes = slots * (4L + 8L + 1L + 1L)
      rowBytes + slotBytes

  /** True when spill is on and this bucket's estimate is strictly above the budget. */
  private[scarlet] def exceeds(bucket: ColumnBatch, conf: EngineConfig): Boolean =
    conf.spillEnabled && retainedBytes(bucket.length) > conf.spillBudgetBytes

  /**
   * Sums one exchanged bucket. Over budget, spills it and returns the merged partial. The caller
   * sums buckets one at a time, so this store is closed before the next bucket starts.
   */
  private[scarlet] def finish(
      bucket: ColumnBatch,
      parallelism: Int,
      batchSize: Int,
      conf: EngineConfig,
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
        morsel => HashAggregate.sumInt64(morsel, keyOrdinal = 0, valueOrdinal = 1),
        partials => HashAggregate.mergeSumPartials(partials, keyOrdinal = 0, valueOrdinal = 1),
        () => HashAggregate.sumInt64(bucket, keyOrdinal = 0, valueOrdinal = 1),
      )
    else HashAggregate.sumInt64(bucket, keyOrdinal = 0, valueOrdinal = 1)

  /** Spill files published since the last [[resetForTest]]. */
  private[scarlet] def filesWrittenForTest: Long = core.filesWrittenForTest

  /** Directory of the store most recently opened, or empty when none has been. */
  private[scarlet] def lastDirectoryForTest: String = core.lastDirectoryForTest

  /** The next spill merge throws after it has folded its first partial and before it returns. */
  private[scarlet] def armMergeFailure(): Unit = core.armMergeFailure()

  /** Clears the file counter, the recorded directory, and an armed merge failure. */
  private[scarlet] def resetForTest(): Unit = core.resetForTest()
