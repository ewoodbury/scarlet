package com.ewoodbury.scarlet.columnar.internal

/**
 * Spill for one int or long shuffle-hash build bucket over its budget.
 *
 * Int: trigger [[HashJoin.retainedBuildBytes]], kernel [[HashJoin.innerInt32]] (in memory via
 * [[ColumnPipeline.innerJoin]]), split [[HashExchange.partitionAllWithin]]. Long:
 * [[LongHashJoin.retainedBuildBytes]], [[LongHashJoin.innerInt64]] (in memory via
 * [[ColumnPipeline.longInnerJoin]]), [[HashExchange.partitionAllInt64Within]]. Broadcast,
 * sort-merge, and outer long joins do not spill. An empty probe publishes the empty join batch and
 * writes nothing. Shared spill, null-key, and refusal policy: `docs/SPILL-AND-NULLS.md`.
 */
private[scarlet] val HashJoinSpill: HashJoinSpillCore = HashJoinSpillCore(
  "hash join spill probe failed",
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

private[scarlet] val LongHashJoinSpill: HashJoinSpillCore = HashJoinSpillCore(
  "long hash join spill probe failed",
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
