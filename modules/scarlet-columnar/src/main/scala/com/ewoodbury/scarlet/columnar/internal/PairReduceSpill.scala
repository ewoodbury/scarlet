package com.ewoodbury.scarlet.columnar.internal
import com.ewoodbury.scarlet.core.internal.EngineConfig

/**
 * Spills one post-exchange `reduceByKey` bucket of fixed-width pairs that does not fit in its
 * budget. `width` is the key and value size in bytes; `reduce` is the in-memory kernel for one
 * batch and the caller's op.
 *
 * Estimate: [[retainedBytes]] for that kernel (not a live-set measurement). `emptySplit` is what
 * an empty spill split publishes. Shared spill, null-key, and refusal policy:
 * `docs/SPILL-AND-NULLS.md`.
 */
private[scarlet] final class PairReduceSpill[Op](
    width: Long,
    partitionAll: (Vector[ColumnBatch], Int, Int) => Vector[ColumnBatch],
    reduce: (ColumnBatch, Op) => ColumnBatch,
    emptySplit: (ColumnBatch, Op) => ColumnBatch,
):

  /** Thrown when a test asks the next spill merge to fail before it publishes. */
  val MergeFailed: String = BucketSpillCore.MergeFailed

  private val core = new BucketSpillCore

  /**
   * Estimated retained bytes of the open reduce table for `rows` bucket rows.
   *
   * `rows * (width + width + 1)` is the key, the value, and one validity byte per row. Validity is
   * stored in bits; charging a byte rounds it up and covers both bitmaps. The slot allowance is
   * [[ColumnHash.tableSize]] slots, each charged `width + width + 1 + 4` for the key, the value,
   * the occupancy byte, and the slot index. The table has no seen byte. An empty bucket is `0`:
   * the in-memory reduce returns before it builds a table.
   */
  def retainedBytes(rows: Int): Long =
    if (rows <= 0) then 0L
    else
      val rowBytes = rows.toLong * (width + width + 1L)
      val slots = ColumnHash.tableSize(rows).toLong
      rowBytes + slots * (width + width + 1L + 4L)

  /** True when spill is on and this bucket's estimate is strictly above the budget. */
  def exceeds(bucket: ColumnBatch, conf: EngineConfig): Boolean =
    conf.spillEnabled && retainedBytes(bucket.length) > conf.spillBudgetBytes

  /**
   * Reduces one exchanged bucket. Over budget, spills it and returns the merged partial. The
   * caller reduces buckets one at a time, so this store is closed before the next bucket starts.
   */
  def finish(
      bucket: ColumnBatch,
      parallelism: Int,
      batchSize: Int,
      conf: EngineConfig,
      op: Op,
  ): ColumnBatch =
    if (exceeds(bucket, conf)) then
      core.spill(
        bucket,
        parallelism,
        batchSize,
        conf,
        retainedBytes(bucket.length),
        (input, parts, workers) => partitionAll(Vector(input), parts, workers),
        morsel => reduce(morsel, op),
        partials => reduce(ColumnBatches.concat(partials), op),
        () => emptySplit(bucket, op),
      )
    else reduce(bucket, op)

  /** Spill files published since the last [[resetForTest]]. */
  def filesWrittenForTest: Long = core.filesWrittenForTest

  /** Directory of the store most recently opened, or empty when none has been. */
  def lastDirectoryForTest: String = core.lastDirectoryForTest

  /** The next spill merge throws after it has folded its first partial and before it returns. */
  def armMergeFailure(): Unit = core.armMergeFailure()

  /** Clears the file counter, the recorded directory, and an armed merge failure. */
  def resetForTest(): Unit = core.resetForTest()

/**
 * `(Int, Int)` pairs: [[HashReduce.int32]], split [[HashExchange.partitionAll]]. An empty split
 * reduces the original bucket.
 */
private[scarlet] val HashReduceSpill: PairReduceSpill[HashReduce.IntBinOp] = PairReduceSpill(
  4L,
  (batches, parts, workers) =>
    HashExchange
      .partitionAll(batches, keyOrdinal = 0, numPartitions = parts, parallelism = workers),
  (batch, op) => HashReduce.int32(batch, keyOrdinal = 0, valueOrdinal = 1, op),
  (bucket, op) => HashReduce.int32(bucket, keyOrdinal = 0, valueOrdinal = 1, op),
)

/**
 * `(Long, Long)` pairs: [[LongHashReduce.int64]], split [[HashExchange.partitionAllInt64]]. An
 * empty split is refused.
 */
private[scarlet] val LongHashReduceSpill: PairReduceSpill[LongHashReduce.LongBinOp] =
  PairReduceSpill(
    8L,
    (batches, parts, workers) =>
      HashExchange.partitionAllInt64(
        batches,
        keyOrdinal = 0,
        numPartitions = parts,
        parallelism = workers,
      ),
    (batch, op) => LongHashReduce.int64(batch, keyOrdinal = 0, valueOrdinal = 1, op),
    (_, _) => throw new IllegalStateException("spill produced no morsels for a non-empty bucket"),
  )
