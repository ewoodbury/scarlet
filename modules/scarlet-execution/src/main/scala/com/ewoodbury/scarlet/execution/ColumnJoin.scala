package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.{ColumnBatch, WideJoin}
import com.ewoodbury.scarlet.core.*

/**
 * Joins staged column batches with the existing [[WideJoin]] kernels, matching [[WideRun]]. A hash
 * join splits both sides in memory with the same bucket rule as [[WideJoin.hash]] and emits one
 * partition per [[ScarletConf.defaultShufflePartitions]] bucket. A broadcast join probes the
 * already-local build and gathers to one partition. Neither path writes through the job-scoped
 * shuffle: on a single node the batches are already local, and a prior both-side shuffle plus a
 * width-1 re-split was extra work [[WideRun]] does not do.
 */
private[execution] object ColumnJoin:

  def run(
      left: Seq[Partition[_]],
      right: Seq[Partition[_]],
      leftKey: Int,
      rightKey: Int,
      broadcast: Boolean,
      outer: Boolean,
      query: QueryContext,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    if broadcast then broadcastJoin(left, right, leftKey, rightKey, outer)
    else hashJoin(left, right, leftKey, rightKey, outer, query)

  private def hashJoin(
      left: Seq[Partition[_]],
      right: Seq[Partition[_]],
      leftKey: Int,
      rightKey: Int,
      outer: Boolean,
      query: QueryContext,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    val leftFields = schemaOf(left, "left")
    val rightFields = schemaOf(right, "right")
    val width = math.max(query.conf.defaultShufflePartitions, 1)
    val (outFields, out) =
      if outer then
        WideJoin.hashLeft(
          batchesOf(left),
          batchesOf(right),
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
          batchesOf(left),
          batchesOf(right),
          leftFields,
          rightFields,
          leftKey,
          rightKey,
          width,
          query.conf,
          buckets(query),
        )
    out.map(batch => Partition(Seq(WideColumnExchange.ColumnSlice(outFields, batch))))

  private def broadcastJoin(
      left: Seq[Partition[_]],
      right: Seq[Partition[_]],
      leftKey: Int,
      rightKey: Int,
      outer: Boolean,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    val leftFields = schemaOf(left, "left")
    val rightFields = schemaOf(right, "right")
    val (outFields, batch) =
      if outer then
        WideJoin.broadcastLeft(
          batchesOf(left),
          batchesOf(right),
          leftFields,
          rightFields,
          leftKey,
          rightKey,
        )
      else
        WideJoin.broadcast(
          batchesOf(left),
          batchesOf(right),
          leftFields,
          rightFields,
          leftKey,
          rightKey,
        )
    Seq(Partition(Seq(WideColumnExchange.ColumnSlice(outFields, batch))))

  private def buckets(query: QueryContext): WideJoin.BucketEval =
    (ids, worker) =>
      query.mapMorsels(ids, math.max(query.conf.threadPoolSize, 1)) { (_, id) =>
        worker(id)
      }

  private def schemaOf(parts: Seq[Partition[_]], side: String): Vector[ColumnField] =
    parts.iterator
      .flatMap(WideColumnExchange.slicesOf)
      .map(_.fields)
      .find(_.nonEmpty)
      .getOrElse(throw new IllegalStateException(s"wide join $side has no schema"))

  private def batchesOf(parts: Seq[Partition[_]]): Seq[ColumnBatch] =
    parts.iterator.flatMap(WideColumnExchange.slicesOf).map(_.batch).toVector
