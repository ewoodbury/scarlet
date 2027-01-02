package com.ewoodbury.scarlet.execution

import java.util.concurrent.ConcurrentLinkedQueue

import scala.collection.mutable.ArrayBuffer
import scala.jdk.CollectionConverters.*

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{Measure, Partition}
import com.ewoodbury.scarlet.execution.Executor.Piece
import com.ewoodbury.scarlet.execution.WideColumnExchange.ColumnSlice

/**
 * Groups the rows of a join that went through files. Each worker folds the rows it gets to partial
 * groups, and writes those to files too when they do not fit.
 */
@SuppressWarnings(
  Array("org.wartremover.warts.Var", "org.wartremover.warts.MutableDataStructures"),
)
private[execution] final class SpilledGroup private (
    fields: Vector[ColumnField],
    keys: Vector[Int],
    measures: Vector[Measure],
    after: Vector[Piece],
    fold: SpilledGroup.Fold,
    query: QueryContext,
) extends RowSink,
      AutoCloseable:

  private val merge = LocalGroup.mergeOf(keys.size, measures)
  private val outFields = fold(Seq(ColumnSlices.empty(fields)), fields)._1
  private val follow = GroupSpill.plan(outFields, after, keys.size)
  private val found = new ConcurrentLinkedQueue[ColumnBatch]
  private val spill = new GroupSpill(
    keys.size,
    merged,
    groups => GroupSpill.runPlan(follow, groups),
    query,
  )

  private def merged(partials: Vector[ColumnBatch]): ColumnBatch =
    FusedScanGroup.mergePartialBatches(partials, outFields, merge)

  def open(elsewhere: HeldBytes.Arrays): RowSink.Worker = new RowSink.Worker:
    private val pending = new ArrayBuffer[ColumnBatch]
    private val pendingBytes = new HeldBytes(elsewhere)
    private var pendingRows = 0
    private val partials = new ArrayBuffer[ColumnBatch]
    private val partialBytes = new HeldBytes(elsewhere)
    private var partialRows = 0
    private val reserved = new SpillReservation(query.memory)

    def add(batch: ColumnBatch, at: Int): Unit =
      pending += batch
      pendingBytes.add(batch)
      pendingRows += batch.length
      if pendingRows >= SpilledGroup.FoldRows then foldPending()
      reserve()

    private def held: Long = pendingBytes.total + partialBytes.total

    private def reserve(): Unit =
      if !reserved.fitsOrLittle(held) then
        foldPending()
        if keys.nonEmpty then
          spill.add(partials)
          clearPartials()
        reserved.set(held)

    private def foldPending(): Unit =
      if pendingRows > 0 then
        val partial = fold(pending.toVector, fields)._2
        pending.clear()
        pendingBytes.clear()
        pendingRows = 0
        if partial.length > 0 then hold(partial)
        if partials.sizeIs >= SpilledGroup.MergeCount &&
          (keys.isEmpty || partialRows <= SpilledGroup.MergeRows)
        then
          val one = merged(partials.toVector)
          clearPartials()
          hold(one)

    private def hold(partial: ColumnBatch): Unit =
      partials += partial
      partialBytes.add(partial)
      partialRows += partial.length

    private def clearPartials(): Unit =
      partials.clear()
      partialBytes.clear()
      partialRows = 0

    def finish(): Unit =
      foldPending()
      partials.foreach(found.add)
      clearPartials()
      reserved.close()

    def close(): Unit = reserved.close()

  /**
   * The groups of all rows, in the usual number of partitions, and how many pieces this ran: the
   * group itself, plus any following piece the spill used on each part. The spill path is the only
   * one that runs the following pieces; the other path leaves them to the caller.
   */
  def result(): (Int, Seq[Partition[ColumnSlice]]) =
    val partials = found.asScala.toVector.filter(_.length > 0)
    found.clear()
    if keys.isEmpty then
      val one =
        if partials.isEmpty then fold(Seq(ColumnSlices.empty(fields)), fields)._2
        else if partials.sizeIs == 1 then partials.headOption.get
        else merged(partials)
      (1, ColumnSlices.one(outFields, one))
    // The split and the tables that finish it take about as much again as the partial groups.
    else if spill.used ||
      query.memory.enabled && !query.memory.fitsSpillable(3L * HeldBytes.of(partials.iterator))
    then
      spill.add(partials)
      val (spillFields, batches) = spill.finish()
      val keptFields =
        if spillFields.nonEmpty then spillFields
        else if follow.steps.nonEmpty then GroupSpill.planFields(follow)
        else outFields
      follow.next.flatMap(_ => GroupSpill.mergeNext(follow, batches)) match
        case Some((mergedFields, merged)) =>
          (1 + follow.extra, Seq(Partition(Seq(ColumnSlice(mergedFields, merged)))))
        case None =>
          (1 + follow.extra, ColumnGroup.spread(batches, keptFields, query))
    else if partials.isEmpty then (1, FusedScanGroup.emptyKeyed(fields, query, fold))
    else (1, ColumnGroup.finishPartials(partials, outFields, keys, measures, query))

  def close(): Unit = spill.close()

private[execution] object SpilledGroup:

  private[execution] type Fold =
    (Seq[ColumnBatch], Vector[ColumnField]) => (Vector[ColumnField], ColumnBatch)

  /** Rows that a worker folds at once. */
  private[execution] val FoldRows = 65536

  /** A worker merges this many partial tables when they have few groups. */
  private val MergeCount = 16
  private val MergeRows = 16384

  /** The sink for a group whose measures [[LocalGroup.mergeable]] accepts. */
  def over(
      fields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
      fold: Fold,
      query: QueryContext,
  ): SpilledGroup = new SpilledGroup(fields, keys, measures, Vector.empty, fold, query)

  /** The sink for `piece`, or None when its groups cannot be made of partial ones. */
  def of(
      fields: Vector[ColumnField],
      piece: Piece,
      after: Vector[Piece],
      query: QueryContext,
  ): Option[SpilledGroup] =
    val parts: Option[(Vector[Int], Vector[Measure], Fold)] = piece match
      case Piece.GroupList(keys, measures) =>
        Some(
          (
            keys,
            measures,
            (batches, in) =>
              val ungrouped =
                if keys.isEmpty then WideUngrouped.aggregate(batches, in, measures) else None
              ungrouped
                .orElse(WideGroup.listed(batches, in, keys, measures))
                .getOrElse(WideGroupList.aggregate(batches, in, keys, measures)),
          ),
        )
      case Piece.Group(key, measure, key2, None, textMin) =>
        Some(
          (
            Vector(key) ++ key2,
            ColumnSpill.classicMeasures(fields, measure, None, textMin),
            (batches, in) => WideGroup.aggregate(batches, in, key, measure, key2, None, textMin),
          ),
        )
      case _ => None
    parts.collect {
      case (keys, measures, fold) if mergeable(fields, keys, measures) =>
        new SpilledGroup(fields, keys, measures, after, fold, query)
    }

  /**
   * The rows of such a join come in no particular order, so a float sum may as well be made of
   * partial sums. A group in memory keeps the order of its rows instead.
   */
  private def mergeable(
      fields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
  ): Boolean =
    keys.distinct.size == keys.size &&
      keys.forall(at => fields.lift(at).exists(field => KeyHash.supports(field.kind))) &&
      measures.forall(FusedScanGroup.ungroupedMergeable(fields, _))
