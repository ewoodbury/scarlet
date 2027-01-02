package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.Partition
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

/**
 * Joins staged column batches with the existing [[WideJoin]] kernels. A hash join splits both
 * sides in memory with the same bucket rule as [[WideJoin.hash]] and emits one partition per
 * [[com.ewoodbury.scarlet.core.internal.EngineConfig.defaultPartitions]] bucket. A broadcast join
 * probes the already-local build and emits one partition per probe batch. Neither path writes
 * through the job-scoped shuffle: on a single node the batches are already local, and a prior
 * both-side shuffle plus a width-1 re-split would be extra work.
 *
 * When [[JoinLiveness]] proves which join output ordinals a consumer reads, each input is first
 * projected to the kept ordinals plus its key (`project` shares column arrays), the join runs
 * unchanged on the narrower inputs, and only the kept output ordinals are emitted, compacted in
 * ascending order. [[JoinLiveness]] rewrites the pieces above the join to the compact ordinals,
 * and declines the whole pruning when a piece cannot be rewritten. A key that the consumer does
 * not read is still dropped from the output when the inputs were already only that key plus the
 * kept columns: the rewrite has already moved the pieces onto the compact ordinals. Pruning is
 * skipped when either side is empty, so empty-side and outer-join output stays on the unpruned
 * path.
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
      others: Vector[(Int, Int)] = Vector.empty,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    val leftFields = ColumnSlices.fields(left, "wide join left has no schema")
    val rightFields = ColumnSlices.fields(right, "wide join right has no schema")
    val leftBatches = ColumnSlices.batches(left)
    val rightBatches = ColumnSlices.batches(right)
    prunePlan(
      keep,
      leftFields,
      rightFields,
      leftKey,
      rightKey,
      others,
      leftBatches,
      rightBatches,
    ) match
      case Some(plan) =>
        val (_, out) = joinBatches(
          plan.leftBatches,
          plan.rightBatches,
          plan.leftFields,
          plan.rightFields,
          plan.leftKey,
          plan.rightKey,
          others.map((l, r) => (plan.keptLeft.indexOf(l), plan.keptRight.indexOf(r))),
          broadcast,
          outer,
          query,
        )
        compact(out, plan, keep, leftFields, rightFields, rightKey)
      case _ =>
        val (outFields, out) = joinBatches(
          leftBatches,
          rightBatches,
          leftFields,
          rightFields,
          leftKey,
          rightKey,
          others,
          broadcast,
          outer,
          query,
        )
        takeKept(out, outFields, keep)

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
      others: Vector[(Int, Int)],
      leftBatches: Seq[ColumnBatch],
      rightBatches: Seq[ColumnBatch],
  ): Option[PrunePlan] = keep.flatMap { wanted =>
    val keptLeft =
      (wanted.filter(_ < leftFields.size) + leftKey ++ others.map(_._1)).toVector.sorted
    val keptRight =
      (
        wanted
          .filter(_ >= leftFields.size)
          .map { output =>
            val r = output - leftFields.size
            r + (if r >= rightKey then 1 else 0)
          } + rightKey ++ others.map(_._2)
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
      others: Vector[(Int, Int)],
      broadcast: Boolean,
      outer: Boolean,
      query: QueryContext,
      deliver: Option[ColumnBatch => Unit] = None,
  ): (Vector[ColumnField], Seq[ColumnBatch]) =
    // The build side is the right input. Reserve its retained estimate for the call, so a
    /* `memoryLimitBytes` limit fails with MemoryLimitExceededException instead of unbounded
     * growth. */
    val estimate =
      buildEstimate(rightBatches, rightFields.lift(rightKey), others.nonEmpty) + copied(
        rightBatches,
      )
    query.memory.withReservation(estimate) {
      val buckets = deliver match
        case Some(take) => delivering(leftFields, rightFields, rightKey, take)
        case None => bucketsOf(leftBatches, rightBatches, query)
      if broadcast then
        if outer then
          WideJoin.broadcastLeftBatches(
            leftBatches,
            rightBatches,
            leftFields,
            rightFields,
            leftKey,
            rightKey,
            buckets,
            others,
          )
        else
          WideJoin.broadcastBatches(
            leftBatches,
            rightBatches,
            leftFields,
            rightFields,
            leftKey,
            rightKey,
            buckets,
            others,
          )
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
          buckets,
          others,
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
          buckets,
          others,
        )
    }

  /** What the build side takes once more, as one batch, when it comes in several. */
  private def copied(batches: Seq[ColumnBatch]): Long =
    val filled = batches.filter(_.length > 0)
    if filled.sizeIs < 2 then 0L else HeldBytes.ofRows(filled.iterator)

  /** Retained build-table estimate for the right input, priced by its key kind. */
  private def buildEstimate(
      batches: Seq[ColumnBatch],
      keyField: Option[ColumnField],
      paired: Boolean,
  ): Long =
    val rows = batches.iterator.map(_.length).sum
    keyField.fold(rows.toLong * 32L + 1024L) { field =>
      field.kind match
        case kind if paired => JoinProbe.indexBytes(kind, paired, rows)
        case ColumnKind.Int32 => HashJoin.retainedBuildBytes(rows)
        case ColumnKind.Int64 | ColumnKind.Date | ColumnKind.Timestamp | ColumnKind.Time |
            ColumnKind.Decimal(_, _) =>
          LongHashJoin.retainedBuildBytes(rows)
        case ColumnKind.Utf8 => JoinProbe.indexBytes(field.kind, paired = false, rows)
        case _ => rows.toLong * 32L + 1024L
    }

  /**
   * Emits only the kept output ordinals, in ascending order, so downstream pieces read the compact
   * columns `JoinLiveness` rewrote them to. Pruned ordinals are dropped, not padded.
   */
  private def compact(
      out: Seq[ColumnBatch],
      plan: PrunePlan,
      keep: Option[Set[Int]],
      leftFields: Vector[ColumnField],
      rightFields: Vector[ColumnField],
      rightKey: Int,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    // Only the consumer's `keep` ordinals, ascending: `prunePlan` also carries the join keys,
    // which the remapped pieces above the join do not read.
    val picked = compactPicked(plan, keep, leftFields, rightFields, rightKey)
    out.map(batch => ColumnSlices.slice(picked.fields, picked.project(batch)))

  /**
   * Drops output columns outside `keep` when input pruning was a no-op. `prunePlan` keeps each
   * join key, so a consumer that never reads the key still sees it in the full output unless it is
   * removed here. The pieces above the join already use the compact positions.
   */
  private def takeKept(
      out: Seq[ColumnBatch],
      fields: Vector[ColumnField],
      keep: Option[Set[Int]],
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    val picked = keptPicked(fields, keep)
    out.map(batch => ColumnSlices.slice(picked.fields, picked.project(batch)))

  /**
   * The columns [[run]] emits. Empty when a side has no schema, which is the same failure `run`
   * reports.
   */
  def outputFields(
      left: Seq[Partition[?]],
      right: Seq[Partition[?]],
      leftKey: Int,
      rightKey: Int,
      keep: Option[Set[Int]],
      others: Vector[(Int, Int)],
  ): Vector[ColumnField] =
    val leftFields = ColumnSlices.fields(left, "wide join left has no schema")
    val rightFields = ColumnSlices.fields(right, "wide join right has no schema")
    picked(keep, leftFields, rightFields, leftKey, rightKey, others, left, right) match
      case Laid.Pruned(_, _, cols) => cols.fields
      case Laid.Full(_, _, _, _, cols) => cols.fields

  /**
   * Joins like [[run]] and gives each non-empty output batch to `consume`. The batch is not kept,
   * so a count can fold it and let it go. Buckets run one at a time: the join kernel retains
   * whatever the bucket function returns, and a parallel sink would hold one batch per worker.
   */
  def each(
      left: Seq[Partition[?]],
      right: Seq[Partition[?]],
      leftKey: Int,
      rightKey: Int,
      broadcast: Boolean,
      outer: Boolean,
      query: QueryContext,
      keep: Option[Set[Int]] = None,
      others: Vector[(Int, Int)] = Vector.empty,
  )(consume: ColumnBatch => Unit): Unit =
    val leftFields = ColumnSlices.fields(left, "wide join left has no schema")
    val rightFields = ColumnSlices.fields(right, "wide join right has no schema")
    val choice = picked(keep, leftFields, rightFields, leftKey, rightKey, others, left, right)
    val _ = choice match
      case laid: Laid.Pruned =>
        joinBatches(
          laid.plan.leftBatches,
          laid.plan.rightBatches,
          laid.plan.leftFields,
          laid.plan.rightFields,
          laid.plan.leftKey,
          laid.plan.rightKey,
          laid.others,
          broadcast,
          outer,
          query,
          Some(batch => consume(laid.picked.project(batch))),
        )
      case laid: Laid.Full =>
        joinBatches(
          laid.leftBatches,
          laid.rightBatches,
          laid.leftFields,
          laid.rightFields,
          leftKey,
          rightKey,
          others,
          broadcast,
          outer,
          query,
          Some(batch => consume(laid.picked.project(batch))),
        )

  /** What [[run]] and [[each]] join, and the columns the consumer reads. */
  private def picked(
      keep: Option[Set[Int]],
      leftFields: Vector[ColumnField],
      rightFields: Vector[ColumnField],
      leftKey: Int,
      rightKey: Int,
      others: Vector[(Int, Int)],
      left: Seq[Partition[?]],
      right: Seq[Partition[?]],
  ): Laid =
    val leftBatches = ColumnSlices.batches(left)
    val rightBatches = ColumnSlices.batches(right)
    prunePlan(
      keep,
      leftFields,
      rightFields,
      leftKey,
      rightKey,
      others,
      leftBatches,
      rightBatches,
    ) match
      case Some(plan) =>
        Laid.Pruned(
          plan,
          others.map((l, r) => (plan.keptLeft.indexOf(l), plan.keptRight.indexOf(r))),
          compactPicked(plan, keep, leftFields, rightFields, rightKey),
        )
      case None =>
        Laid.Full(
          leftBatches,
          rightBatches,
          leftFields,
          rightFields,
          keptPicked(WideJoin.outputFields(leftFields, rightFields, rightKey), keep),
        )

  private enum Laid:
    case Pruned(plan: PrunePlan, others: Vector[(Int, Int)], picked: Picked)
    case Full(
        leftBatches: Seq[ColumnBatch],
        rightBatches: Seq[ColumnBatch],
        leftFields: Vector[ColumnField],
        rightFields: Vector[ColumnField],
        picked: Picked,
    )

  /** Columns a consumer reads, and how one join batch becomes that batch. */
  private final case class Picked(fields: Vector[ColumnField], project: ColumnBatch => ColumnBatch)

  private def keptPicked(fields: Vector[ColumnField], keep: Option[Set[Int]]): Picked =
    keep match
      case Some(wanted) if wanted.nonEmpty =>
        val kept = wanted.toVector.sorted
        require(
          kept.forall(ordinal => ordinal >= 0 && ordinal < fields.size),
          "a kept ordinal was not produced",
        )
        if kept.size == fields.size then Picked(fields, batch => batch)
        else
          Picked(
            kept.flatMap(fields.lift),
            batch => takeColumns(batch, kept, ordinal => s"join output column $ordinal missing"),
          )
      case _ => Picked(fields, batch => batch)

  /** Same column choice as [[compact]], without the batches. */
  private def compactPicked(
      plan: PrunePlan,
      keep: Option[Set[Int]],
      leftFields: Vector[ColumnField],
      rightFields: Vector[ColumnField],
      rightKey: Int,
  ): Picked =
    val fullFields = WideJoin.outputFields(leftFields, rightFields, rightKey)
    val producedAt = new Array[Int](fullFields.size)
    java.util.Arrays.fill(producedAt, -1)
    plan.keptLeft.zipWithIndex.foreach { case (input, produced) => producedAt(input) = produced }
    val rightProduced =
      plan.keptRight
        .filterNot(_ == rightKey)
        .map(input => leftFields.size + input - (if input > rightKey then 1 else 0))
    rightProduced.zipWithIndex.foreach { case (output, at) =>
      producedAt(output) = plan.keptLeft.size + at
    }
    val kept =
      keep.getOrElse(Set.empty).toVector.filter(ordinal => producedAt(ordinal) >= 0).sorted
    require(kept.size == keep.getOrElse(Set.empty).size, "a kept ordinal was not produced")
    val ordinals = kept.map(ordinal => producedAt(ordinal))
    val producedFields =
      plan.keptLeft.flatMap(leftFields.lift) ++
        plan.keptRight.filterNot(_ == rightKey).flatMap(rightFields.lift)
    Picked(
      ordinals.flatMap(producedFields.lift),
      batch => takeColumns(batch, ordinals, ordinal => s"produced column $ordinal missing"),
    )

  /** The columns `ordinals` of `batch`, in that order. */
  private def takeColumns(
      batch: ColumnBatch,
      ordinals: Vector[Int],
      missing: Int => String,
  ): ColumnBatch =
    val (types, columns) = ordinals.map { ordinal =>
      batch.columns.lift(ordinal) match
        case Some(column) => (column.logicalType, column)
        case None => throw new IllegalStateException(missing(ordinal))
    }.unzip
    new ColumnBatch(types, columns, batch.length)

  /**
   * One bucket at a time. [[WideJoin]] keeps the batch this returns, so the real rows go to `take`
   * and the vector keeps a shared empty batch.
   */
  private def delivering(
      leftFields: Vector[ColumnField],
      rightFields: Vector[ColumnField],
      rightKey: Int,
      take: ColumnBatch => Unit,
  ): WideJoin.BucketEval =
    val blank = ColumnSlices.empty(WideJoin.outputFields(leftFields, rightFields, rightKey))
    (ids, fn) =>
      ids.map { id =>
        val batch = fn(id)
        if batch.length > 0 then take(batch)
        blank
      }

  /** A join of so few rows, and so few possible matches, ends before other threads could help. */
  private val FewRows = 4096L
  private val FewMatches = 1L << 20

  private def bucketsOf(
      left: Seq[ColumnBatch],
      right: Seq[ColumnBatch],
      query: QueryContext,
  ): WideJoin.BucketEval =
    val leftRows = left.iterator.map(_.length.toLong).sum
    val rightRows = right.iterator.map(_.length.toLong).sum
    val few = leftRows + rightRows <= FewRows && leftRows * rightRows <= FewMatches
    val workers = if few then 1 else math.max(query.conf.threadPoolSize, 1)
    (ids, worker) =>
      query.mapMorsels(ids, workers) { (_, id) =>
        worker(id)
      }
