package com.ewoodbury.scarlet.columnar

import com.ewoodbury.scarlet.core.ScarletConf

/**
 * Spills one int shuffle-hash build bucket that does not fit in its budget.
 *
 * The trigger is [[HashJoin.retainedBuildBytes]] for the bucket's row count, the estimate
 * [[HashJoin.openInt32]] uses before it allocates. Spill is off unless
 * [[ScarletConf.spillEnabled]] is set. A bucket at or under [[ScarletConf.spillBudgetBytes]], and
 * every bucket while spill is off, is joined with [[HashJoin.innerInt32]].
 * [[ColumnPipeline.innerJoin]] keeps the in-memory [[MorselScheduler]] path when no bucket
 * exceeds.
 *
 * An empty probe bucket publishes [[ColumnBatches.emptyIntJoin]] and writes nothing, even when the
 * build bucket is over budget. An over-budget bucket opens one [[SpillStore]] and closes it before
 * the next bucket. Under-budget buckets open no store. The file count of a store is that bucket's
 * split, so `spillMaxFiles` is not summed across buckets.
 *
 * The split is [[HashExchange.partitionAllWithin]]. The piece is
 * `floorMod(floorDiv(key, parentWidth), parts)`, with `parentWidth` the shuffle width. Null keys
 * are dropped. Each non-empty build piece is one spill file. Morsels of a large piece share that
 * file. The probe is not spilled. Each piece is read back, refused when its estimate is still over
 * the budget, and probed with [[HashJoin.innerInt32]]. One build table is open at a time. The
 * piece outputs are concatenated into that bucket's batch. The result is one batch per shuffle
 * bucket, in bucket order.
 *
 * [[JoinSpill]] is the broadcast path. It publishes `(key, probe, build)` from one store. This
 * path publishes `(key, build, probe)` and does not call [[JoinSpill.finish]]. The long path is
 * [[LongHashJoinSpill]]. A string shuffle-hash build bucket spills through
 * [[StringHashJoinSpill]], not this object. The bucket and its sub-partitioned copy stay resident.
 * The store is deleted before the call returns, on success and on throw.
 */
private[scarlet] object HashJoinSpill:

  /** Thrown when a test asks the second over-budget bucket to fail before it probes. */
  private[scarlet] val ProbeFailed: String = "hash join spill probe failed"

  private val core = HashJoinSpillCore(
    ProbeFailed,
    HashJoin.retainedBuildBytes,
    ColumnBatches.emptyIntJoin,
    (bucket, parentWidth, parts, parallelism) =>
      HashExchange.partitionAllWithin(
        Vector(bucket),
        keyOrdinal = 0,
        parentWidth = parentWidth,
        parts = parts,
        parallelism = parallelism,
      ),
    (build, probe) =>
      HashJoin.innerInt32(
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
