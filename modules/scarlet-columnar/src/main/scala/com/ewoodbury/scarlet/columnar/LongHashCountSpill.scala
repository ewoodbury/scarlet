package com.ewoodbury.scarlet.columnar

import com.ewoodbury.scarlet.core.ScarletConf

/**
 * Spills one post-exchange long `countByKey` bucket that does not fit in its budget.
 *
 * [[LongHashCount.inputRowBytes]] estimates the table [[LongHashCount.addCounts]] would keep. It
 * charges every row about to be inserted as its own key, so the bound overestimates when partials
 * share a key. That overestimate is intentional. The charge is an 8-byte key, not the 4-byte key
 * [[HashCount.inputRowBytes]] uses. A bucket at or under the budget, and every bucket while spill
 * is disabled, is counted in memory. A bucket over the budget is sub-partitioned with
 * [[HashExchange.partitionAllInt64]], which uses `Long.hashCode` and drops a null key. This is not
 * [[HashExchange.partitionAll]], and it is not the within-parent quotient a spilled join uses.
 * Each non-empty piece is cut into morsels, and each morsel is written to its own spill file. The
 * morsels are not kept. Each file is read back and counted alone, then [[LongHashCount.addCounts]]
 * on [[ColumnBatches.concat]] of the running partial and the new partial sums counts for the same
 * key. The value column is never read: the bucket is already `(key, count)` partials. A clear
 * validity bit is not an absence bitmap, and this store does not write one. The merged batch is
 * the only result, so a failure during the fold publishes nothing.
 *
 * [[LongHashCount.byKey]], [[LongHashCount.byKeySelected]], and [[ProjectedLongPairCount]] call
 * this, and only for the post-exchange bucket. The partial combine before the exchange stays in
 * memory. One store is open per over-budget bucket and is closed before the next bucket.
 * Under-budget buckets open no store. There is no probe side. The running partial is the result so
 * far, so it is `O(distinct keys)` and cannot be bounded by the budget. A morsel or a fold whose
 * [[LongHashCount.inputRowBytes]] estimate is over the budget throws [[ClosedKernelRefusal]]
 * before its table is allocated. The store deletes its files on that throw.
 * [[HashExchange.partitionAllInt64]] materialises the sub-partitioned copy, and
 * [[ColumnBatches.slice]] materialises one piece's morsels as the fold reaches that piece.
 */
private[scarlet] object LongHashCountSpill:

  private val core = HashCountSpillCore(
    LongHashCount.inputRowBytes,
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
