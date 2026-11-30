package com.ewoodbury.scarlet.columnar

import com.ewoodbury.scarlet.core.ScarletConf

/**
 * Spills one long shuffle-hash build bucket that does not fit in its budget.
 *
 * The trigger is [[LongHashJoin.retainedBuildBytes]] for the bucket's row count, the estimate of
 * the table [[LongHashJoin.innerInt64]] allocates. Spill is off unless
 * [[ScarletConf.spillEnabled]] is set. A bucket at or under [[ScarletConf.spillBudgetBytes]], and
 * every bucket while spill is off, is joined with [[LongHashJoin.innerInt64]].
 * [[ColumnPipeline.longInnerJoin]] keeps the in-memory [[MorselScheduler]] path when no bucket
 * exceeds.
 *
 * An empty probe bucket publishes [[ColumnBatches.emptyLongJoin]] and writes nothing, even when
 * the build bucket is over budget. An over-budget bucket opens one [[SpillStore]] and closes it
 * before the next bucket. Under-budget buckets open no store. The file count of a store is that
 * bucket's split, so `spillMaxFiles` is not summed across buckets.
 *
 * The split is [[HashExchange.partitionAllInt64Within]]. The piece is
 * `floorMod(floorDiv(Long.hashCode(key), parentWidth), parts)`, with `parentWidth` the shuffle
 * width. Null keys are dropped. Each non-empty build piece is one spill file of long pairs.
 * Morsels of a large piece share that file. The probe is not spilled. Each piece is read back,
 * refused when its estimate is still over the budget, and probed with [[LongHashJoin.innerInt64]].
 * One build table is open at a time. The piece outputs are concatenated into that bucket's batch.
 * The result is one batch per shuffle bucket, in bucket order.
 *
 * [[JoinSpill]] is the broadcast path. It publishes `(key, probe, build)` from one store. This
 * path publishes `(key, build, probe)` and does not call [[JoinSpill.finish]]. Broadcast,
 * sort-merge, and outer long joins do not spill. The bucket and its sub-partitioned copy stay
 * resident. The store is deleted before the call returns, on success and on throw.
 */
private[scarlet] object LongHashJoinSpill:

  /** Thrown when a test asks the second over-budget bucket to fail before it probes. */
  private[scarlet] val ProbeFailed: String = "long hash join spill probe failed"

  private val core = HashJoinSpillCore(
    ProbeFailed,
    LongHashJoin.retainedBuildBytes,
    ColumnBatches.emptyLongJoin,
    (bucket, parentWidth, parts, parallelism) =>
      HashExchange.partitionAllInt64Within(
        Vector(bucket),
        keyOrdinal = 0,
        parentWidth = parentWidth,
        parts = parts,
        parallelism = parallelism,
      ),
    (build, probe) =>
      LongHashJoin.innerInt64(
        HashJoin.JoinSide(build, key = 0, value = 1),
        HashJoin.JoinSide(probe, key = 0, value = 1),
      ),
  )

  private[scarlet] def exceeds(bucket: ColumnBatch, conf: ScarletConf): Boolean =
    core.exceeds(bucket, conf)

  private[scarlet] def finish(
      buildBuckets: Vector[ColumnBatch],
      probeBuckets: Vector[ColumnBatch],
      parallelism: Int,
      conf: ScarletConf,
  ): Vector[ColumnBatch] =
    core.finish(buildBuckets, probeBuckets, parallelism, conf)

  private[scarlet] def filesWrittenForTest: Long = core.filesWrittenForTest

  private[scarlet] def lastDirectoryForTest: String = core.lastDirectoryForTest

  private[scarlet] def openTablesForTest: Int = core.openTablesForTest

  private[scarlet] def armProbeFailure(): Unit = core.armProbeFailure()

  private[scarlet] def resetForTest(): Unit = core.resetForTest()
