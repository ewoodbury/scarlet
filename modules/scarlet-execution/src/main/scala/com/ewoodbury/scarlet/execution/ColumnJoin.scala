package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.{ColumnBatch, WideBatch, WideJoin}
import com.ewoodbury.scarlet.core.*

/**
 * Hash-exchanges both sides of a join through the job-scoped shuffle, then joins each bucket with
 * the existing [[WideJoin]] kernels. A hash join emits one partition per
 * [[ScarletConf.defaultShufflePartitions]] bucket, matching [[WideRun]]. A broadcast join
 * materializes the build side through the shuffle and gathers to one partition.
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
    if broadcast then broadcastJoin(left, right, leftKey, rightKey, outer, query)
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
    val par = math.max(query.conf.threadPoolSize, 1)
    val leftId = WideColumnExchange.writeBuckets(
      query.shuffle,
      slicesOf(WideJoin.partition(batchesOf(left), leftFields, leftKey, width), leftFields),
    )
    val rightId = WideColumnExchange.writeBuckets(
      query.shuffle,
      slicesOf(WideJoin.partition(batchesOf(right), rightFields, rightKey, width), rightFields),
    )
    val leftBuckets = WideColumnExchange.readHashed(query.shuffle, leftId, width)
    val rightBuckets = WideColumnExchange.readHashed(query.shuffle, rightId, width)
    // Each bucket is already keyed. width=1 reuses the same kernel, including spill hold.
    query.mapMorsels((0 until width).toVector, par) { (_, index) =>
      val leftBatches =
        batchesOrEmpty(leftBuckets.lift(index), leftFields)
      val rightBatches =
        batchesOrEmpty(rightBuckets.lift(index), rightFields)
      val (outFields, out) =
        if outer then
          WideJoin.hashLeft(
            leftBatches,
            rightBatches,
            leftFields,
            rightFields,
            leftKey,
            rightKey,
            1,
            query.conf,
          )
        else
          WideJoin.hash(
            leftBatches,
            rightBatches,
            leftFields,
            rightFields,
            leftKey,
            rightKey,
            1,
            query.conf,
          )
      val batch = out.lift(0).getOrElse(emptyBatch(outFields))
      Partition(Seq(WideColumnExchange.ColumnSlice(outFields, batch)))
    }

  private def broadcastJoin(
      left: Seq[Partition[_]],
      right: Seq[Partition[_]],
      leftKey: Int,
      rightKey: Int,
      outer: Boolean,
      query: QueryContext,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    val leftFields = schemaOf(left, "left")
    val rightFields = schemaOf(right, "right")
    val id = WideColumnExchange.writeAll(query.shuffle, right)
    val build = WideColumnExchange.readAll(query.shuffle, id)
    val rightBatches =
      if build.isEmpty then Seq(emptyBatch(rightFields)) else build.map(_.batch)
    val leftBatches = batchesOf(left)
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
    Seq(Partition(Seq(WideColumnExchange.ColumnSlice(outFields, batch))))

  private def schemaOf(parts: Seq[Partition[_]], side: String): Vector[ColumnField] =
    parts.iterator
      .flatMap(WideColumnExchange.slicesOf)
      .map(_.fields)
      .find(_.nonEmpty)
      .getOrElse(throw new IllegalStateException(s"wide join $side has no schema"))

  private def batchesOf(parts: Seq[Partition[_]]): Seq[ColumnBatch] =
    parts.iterator.flatMap(WideColumnExchange.slicesOf).map(_.batch).toVector

  private def slicesOf(
      buckets: Array[Seq[ColumnBatch]],
      fields: Vector[ColumnField],
  ): Array[Seq[WideColumnExchange.ColumnSlice]] =
    buckets.map { batches =>
      batches.map(batch => WideColumnExchange.ColumnSlice(fields, batch))
    }

  private def batchesOrEmpty(
      bucket: Option[Seq[WideColumnExchange.ColumnSlice]],
      fields: Vector[ColumnField],
  ): Seq[ColumnBatch] =
    val slices = bucket.getOrElse(Seq.empty[WideColumnExchange.ColumnSlice])
    if slices.isEmpty then Seq(emptyBatch(fields))
    else slices.map(_.batch)

  private def emptyBatch(fields: Vector[ColumnField]): ColumnBatch =
    WideBatch.encode(WidePack.toColumns(Vector.empty, fields))
