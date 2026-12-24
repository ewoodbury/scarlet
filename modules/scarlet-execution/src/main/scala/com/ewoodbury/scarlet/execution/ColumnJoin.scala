package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.WideJoin
import com.ewoodbury.scarlet.core.internal.Partition

/**
 * Joins staged column batches with the existing [[WideJoin]] kernels. A hash join splits both
 * sides in memory with the same bucket rule as [[WideJoin.hash]] and emits one partition per
 * [[com.ewoodbury.scarlet.core.internal.EngineConfig.defaultPartitions]] bucket. A broadcast join
 * probes the already-local build and gathers to one partition. Neither path writes through the
 * job-scoped shuffle: on a single node the batches are already local, and a prior both-side
 * shuffle plus a width-1 re-split would be extra work.
 */
private[execution] object ColumnJoin:

  def run(
      left: Seq[Partition[?]],
      right: Seq[Partition[?]],
      leftKey: Int,
      rightKey: Int,
      broadcast: Boolean,
      outer: Boolean,
      query: QueryContext,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    if broadcast then broadcastJoin(left, right, leftKey, rightKey, outer)
    else hashJoin(left, right, leftKey, rightKey, outer, query)

  private def hashJoin(
      left: Seq[Partition[?]],
      right: Seq[Partition[?]],
      leftKey: Int,
      rightKey: Int,
      outer: Boolean,
      query: QueryContext,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    val leftFields = ColumnSlices.fields(left, "wide join left has no schema")
    val rightFields = ColumnSlices.fields(right, "wide join right has no schema")
    val leftBatches = ColumnSlices.batches(left)
    val rightBatches = ColumnSlices.batches(right)
    val width = math.max(query.conf.defaultPartitions, 1)
    val (outFields, out) =
      if outer then
        WideJoin.hashLeft(
          leftBatches,
          rightBatches,
          leftFields,
          rightFields,
          leftKey,
          rightKey,
          width,
          query.conf,
          buckets(query),
        )
      else
        WideJoin.hash(
          leftBatches,
          rightBatches,
          leftFields,
          rightFields,
          leftKey,
          rightKey,
          width,
          query.conf,
          buckets(query),
        )
    out.map(batch => ColumnSlices.slice(outFields, batch))

  private def broadcastJoin(
      left: Seq[Partition[?]],
      right: Seq[Partition[?]],
      leftKey: Int,
      rightKey: Int,
      outer: Boolean,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    val leftFields = ColumnSlices.fields(left, "wide join left has no schema")
    val rightFields = ColumnSlices.fields(right, "wide join right has no schema")
    val leftBatches = ColumnSlices.batches(left)
    val rightBatches = ColumnSlices.batches(right)
    val (outFields, batch) =
      if outer then
        WideJoin.broadcastLeft(
          leftBatches,
          rightBatches,
          leftFields,
          rightFields,
          leftKey,
          rightKey,
        )
      else
        WideJoin.broadcast(
          leftBatches,
          rightBatches,
          leftFields,
          rightFields,
          leftKey,
          rightKey,
        )
    ColumnSlices.one(outFields, batch)

  private def buckets(query: QueryContext): WideJoin.BucketEval =
    (ids, worker) =>
      query.mapMorsels(ids, math.max(query.conf.threadPoolSize, 1)) { (_, id) =>
        worker(id)
      }
