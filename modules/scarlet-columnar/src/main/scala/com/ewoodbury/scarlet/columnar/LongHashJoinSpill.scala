package com.ewoodbury.scarlet.columnar

import com.ewoodbury.scarlet.core.ScarletConf

/**
 * Spills one long shuffle-hash build bucket that does not fit in its budget.
 *
 * Trigger: [[LongHashJoin.retainedBuildBytes]] / [[LongHashJoin.innerInt64]]. In-memory path:
 * [[ColumnPipeline.longInnerJoin]]. Split: [[HashExchange.partitionAllInt64Within]]. An empty
 * probe publishes [[ColumnBatches.emptyLongJoin]] and writes nothing. Broadcast, sort-merge, and
 * outer long joins do not spill. Shared spill, null-key, and refusal policy:
 * `docs/SPILL-AND-NULLS.md`.
 */

private[scarlet] object LongHashJoinSpill:

  /** Thrown when a test asks the second over-budget bucket to fail before it probes. */
  private[scarlet] val ProbeFailed: String = "long hash join spill probe failed"

  private val core = HashJoinSpillCore(
    ProbeFailed,
    bucket => LongHashJoin.retainedBuildBytes(bucket.length),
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
    morsel => morsel,
    "shuffle-hash build piece",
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
