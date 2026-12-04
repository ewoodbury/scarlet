package com.ewoodbury.scarlet.columnar

import com.ewoodbury.scarlet.core.ScarletConf

/**
 * Spills one int shuffle-hash build bucket that does not fit in its budget.
 *
 * Trigger: [[HashJoin.retainedBuildBytes]] / [[HashJoin.openInt32]]. In-memory path:
 * [[HashJoin.innerInt32]] via [[ColumnPipeline.innerJoin]]. Split:
 * [[HashExchange.partitionAllWithin]]. An empty probe publishes [[ColumnBatches.emptyIntJoin]] and
 * writes nothing. Shared spill, null-key, and refusal policy: `docs/SPILL-AND-NULLS.md`.
 */

private[scarlet] object HashJoinSpill:

  /** Thrown when a test asks the second over-budget bucket to fail before it probes. */
  private[scarlet] val ProbeFailed: String = "hash join spill probe failed"

  private val core = HashJoinSpillCore(
    ProbeFailed,
    bucket => HashJoin.retainedBuildBytes(bucket.length),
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
