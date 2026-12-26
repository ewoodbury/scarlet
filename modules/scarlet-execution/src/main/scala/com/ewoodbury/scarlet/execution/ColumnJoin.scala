package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.{AbsentColumns, ColumnBatch, WideBatch, WideJoin}
import com.ewoodbury.scarlet.core.ColumnField
import com.ewoodbury.scarlet.core.internal.Partition

/**
 * Joins staged column batches with the existing [[WideJoin]] kernels. A hash join splits both
 * sides in memory with the same bucket rule as [[WideJoin.hash]] and emits one partition per
 * [[com.ewoodbury.scarlet.core.internal.EngineConfig.defaultPartitions]] bucket. A broadcast join
 * probes the already-local build and gathers to one partition. Neither path writes through the
 * job-scoped shuffle: on a single node the batches are already local, and a prior both-side
 * shuffle plus a width-1 re-split would be extra work.
 *
 * When [[JoinLiveness]] proves which join output ordinals a consumer reads, each input is first
 * projected to the kept ordinals plus its key (`project` shares column arrays), the join runs
 * unchanged on the narrower inputs, and the full output schema is restored by placing each
 * produced column at its original ordinal and filling pruned ordinals with all-null placeholders
 * of the right kind. Downstream ordinals never shift. Pruning is skipped when either side is
 * empty, so empty-side and outer-join output stays on the unpruned path.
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
      keep: Option[Set[Int]] = None,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    val leftFields = ColumnSlices.fields(left, "wide join left has no schema")
    val rightFields = ColumnSlices.fields(right, "wide join right has no schema")
    val leftBatches = ColumnSlices.batches(left)
    val rightBatches = ColumnSlices.batches(right)
    (
      prunePlan(keep, leftFields, rightFields, leftKey, rightKey, leftBatches, rightBatches),
      leftBatches.headOption,
      rightBatches.headOption,
    ) match
      case (Some(plan), Some(leftTemplate), Some(rightTemplate)) =>
        val (_, out) = joinBatches(
          plan.leftBatches,
          plan.rightBatches,
          plan.leftFields,
          plan.rightFields,
          plan.leftKey,
          plan.rightKey,
          broadcast,
          outer,
          query,
        )
        restore(out, plan, leftFields, rightFields, rightKey, leftTemplate, rightTemplate)
      case _ =>
        val (outFields, out) = joinBatches(
          leftBatches,
          rightBatches,
          leftFields,
          rightFields,
          leftKey,
          rightKey,
          broadcast,
          outer,
          query,
        )
        out.map(batch => ColumnSlices.slice(outFields, batch))

  private case class PrunePlan(
      leftBatches: Seq[ColumnBatch],
      rightBatches: Seq[ColumnBatch],
      leftFields: Vector[ColumnField],
      rightFields: Vector[ColumnField],
      leftKey: Int,
      rightKey: Int,
      keptLeft: Vector[Int],
      keptRight: Vector[Int],
  )

  /** The kept input ordinals for `keep`, or `None` when nothing would be dropped. */
  private def prunePlan(
      keep: Option[Set[Int]],
      leftFields: Vector[ColumnField],
      rightFields: Vector[ColumnField],
      leftKey: Int,
      rightKey: Int,
      leftBatches: Seq[ColumnBatch],
      rightBatches: Seq[ColumnBatch],
  ): Option[PrunePlan] = keep.flatMap { wanted =>
    val keptLeft = (wanted.filter(_ < leftFields.size) + leftKey).toVector.sorted
    val keptRight =
      (
        wanted
          .filter(_ >= leftFields.size)
          .map { output =>
            val r = output - leftFields.size
            r + (if r >= rightKey then 1 else 0)
          } + rightKey
      ).toVector.sorted
    if keptLeft.size == leftFields.size && keptRight.size == rightFields.size then None
    else
      val keptLeftFields = keptLeft.flatMap(leftFields.lift)
      val keptRightFields = keptRight.flatMap(rightFields.lift)
      if keptLeftFields.size != keptLeft.size || keptRightFields.size != keptRight.size then None
      else
        Some(
          PrunePlan(
            leftBatches = leftBatches.map(batch => WideBatch.project(batch, keptLeft)),
            rightBatches = rightBatches.map(batch => WideBatch.project(batch, keptRight)),
            leftFields = keptLeftFields,
            rightFields = keptRightFields,
            leftKey = keptLeft.indexOf(leftKey),
            rightKey = keptRight.indexOf(rightKey),
            keptLeft = keptLeft,
            keptRight = keptRight,
          ),
        )
  }

  private def joinBatches(
      leftBatches: Seq[ColumnBatch],
      rightBatches: Seq[ColumnBatch],
      leftFields: Vector[ColumnField],
      rightFields: Vector[ColumnField],
      leftKey: Int,
      rightKey: Int,
      broadcast: Boolean,
      outer: Boolean,
      query: QueryContext,
  ): (Vector[ColumnField], Seq[ColumnBatch]) =
    if broadcast then
      val (fields, batch) =
        if outer then
          WideJoin.broadcastLeft(
            leftBatches,
            rightBatches,
            leftFields,
            rightFields,
            leftKey,
            rightKey,
            buckets(query),
          )
        else
          WideJoin.broadcast(
            leftBatches,
            rightBatches,
            leftFields,
            rightFields,
            leftKey,
            rightKey,
            buckets(query),
          )
      (fields, Vector(batch))
    else if outer then
      WideJoin.hashLeft(
        leftBatches,
        rightBatches,
        leftFields,
        rightFields,
        leftKey,
        rightKey,
        math.max(query.conf.defaultPartitions, 1),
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
        math.max(query.conf.defaultPartitions, 1),
        query.conf,
        buckets(query),
      )

  private def restore(
      out: Seq[ColumnBatch],
      plan: PrunePlan,
      leftFields: Vector[ColumnField],
      rightFields: Vector[ColumnField],
      rightKey: Int,
      leftTemplate: ColumnBatch,
      rightTemplate: ColumnBatch,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    val fullFields = WideJoin.outputFields(leftFields, rightFields, rightKey)
    val fullWidth = fullFields.size
    // Produced ordinal -> full output ordinal; -1 marks a pruned ordinal.
    val producedAt = new Array[Int](fullWidth)
    java.util.Arrays.fill(producedAt, -1)
    plan.keptLeft.zipWithIndex.foreach { case (input, produced) => producedAt(input) = produced }
    val rightProduced =
      plan.keptRight
        .filterNot(_ == rightKey)
        .map(input => leftFields.size + input - (if input > rightKey then 1 else 0))
    rightProduced.zipWithIndex.foreach { case (output, at) =>
      producedAt(output) = plan.keptLeft.size + at
    }
    out.map { batch =>
      val placeholders = new AbsentColumns(batch.length)
      val (types, columns) =
        (0 until fullWidth).map { ordinal =>
          if producedAt(ordinal) >= 0 then
            batch.columns
              .lift(producedAt(ordinal))
              .map(column => (column.logicalType, column))
              .getOrElse(
                throw new IllegalStateException(s"produced column ${producedAt(ordinal)} missing"),
              )
          else
            val template =
              if ordinal < leftFields.size then leftTemplate.columns.lift(ordinal)
              else
                val input =
                  ordinal - leftFields.size + (if ordinal - leftFields.size >= rightKey then 1
                                               else 0)
                rightTemplate.columns.lift(input)
            template
              .map(found => (found.logicalType, placeholders.column(found, batch.length)))
              .getOrElse(throw new IllegalStateException(s"template column $ordinal missing"))
        }.unzip
      ColumnSlices.slice(
        fullFields,
        new ColumnBatch(types, columns, batch.length),
      )
    }

  private def buckets(query: QueryContext): WideJoin.BucketEval =
    (ids, worker) =>
      query.mapMorsels(ids, math.max(query.conf.threadPoolSize, 1)) { (_, id) =>
        worker(id)
      }
