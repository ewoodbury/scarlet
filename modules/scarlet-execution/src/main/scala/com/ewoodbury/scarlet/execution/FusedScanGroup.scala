package com.ewoodbury.scarlet.execution

import java.util.concurrent.atomic.AtomicInteger

import scala.collection.mutable.ArrayBuffer

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * Fuses a chunked Parquet scan with narrow filter/compute/project steps and partial aggregation
 * directly inside the parallel Parquet decode workers (Audit 3 item 2).
 *
 * Each decode worker receives 4096-row surviving chunks, runs [[NarrowPipeline.run]] in L1/L2
 * cache without materializing whole row-group batches, and folds chunks into bounded per-worker
 * partial tables. After all workers finish, partial tables are merged with the existing
 * [[WideUngrouped]] / [[ColumnGroup.finishPartials]] kernels.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Var",
    "org.wartremover.warts.MutableDataStructures",
    "org.wartremover.warts.SeqApply",
  ),
)
private[execution] object FusedScanGroup:

  /** Rows accumulated per worker before folding into a partial group table. */
  private val FlushRows = 32768

  /**
   * Collapse accumulated partials on a worker once this many low-cardinality partials build up.
   */
  private val CollapseCount = 16

  /** Maximum total partial rows on a worker to trigger an intermediate collapse. */
  private val MaxCollapseRows = 16384

  private val fusedRuns = new AtomicInteger(0)

  private[execution] def fusedRunsForTest: Int = fusedRuns.get()

  private[execution] def resetFusedRunsForTest(): Unit = fusedRuns.set(0)

  def foldGroupList(
      scan: PhysicalOp.Scan,
      steps: Vector[Executor.Step],
      keys: Vector[Int],
      measures: Vector[Measure],
      query: QueryContext,
  ): Option[Seq[Partition[WideColumnExchange.ColumnSlice]]] =
    runFused(scan, steps, keys, _ => measures, query) { (batches, fields) =>
      val ungrouped =
        if keys.isEmpty then WideUngrouped.aggregate(batches, fields, measures) else None
      ungrouped
        .orElse(WideGroup.listed(batches, fields, keys, measures))
        .getOrElse(WideGroupList.aggregate(batches, fields, keys, measures))
    }

  def foldClassicGroup(
      scan: PhysicalOp.Scan,
      steps: Vector[Executor.Step],
      key: Int,
      measure: Int,
      key2: Option[Int],
      textMin: Option[Int],
      query: QueryContext,
  ): Option[Seq[Partition[WideColumnExchange.ColumnSlice]]] =
    val keys = Vector(key) ++ key2.toVector
    def measuresOf(fields: Vector[ColumnField]): Vector[Measure] =
      ColumnSpill.classicMeasures(fields, measure, None, textMin)
    runFused(scan, steps, keys, measuresOf, query) { (batches, fields) =>
      WideGroup.aggregate(batches, fields, key, measure, key2, None, textMin)
    }

  private def runFused(
      scan: PhysicalOp.Scan,
      steps: Vector[Executor.Step],
      keys: Vector[Int],
      measuresOf: Vector[ColumnField] => Vector[Measure],
      query: QueryContext,
  )(
      fold: (Seq[ColumnBatch], Vector[ColumnField]) => (Vector[ColumnField], ColumnBatch),
  ): Option[Seq[Partition[WideColumnExchange.ColumnSlice]]] =
    scan.partitions match
      case sp: TableScanStream.ScanPartitions if sp.canFoldChunks && !query.memory.enabled =>
        val schema = sp.schema
        val (postFields, _) =
          if steps.isEmpty then (schema, ColumnSlices.empty(schema))
          else NarrowPipeline.run(schema, ColumnSlices.empty(schema), steps, 0, 0)
        val measures = measuresOf(postFields)
        if !eligible(postFields, keys, measures) then None
        else
          val names = sp.projection.getOrElse(schema.map(_.name))
          val byName = names.zipWithIndex.toMap
          val schemaSlot = schema.map(f => byName.getOrElse(f.name, -1)).toArray
          val par = math.max(query.conf.threadPoolSize, 1)
          val merge = LocalGroup.mergeOf(keys.size, measures)

          val trackedAccs = new java.util.concurrent.ConcurrentLinkedQueue[WorkerAcc]()

          final class WorkerAcc:
            val nulls = new TableScanStream.NullPool()
            val pending = new ArrayBuffer[ColumnBatch](8)
            var pendingRows: Int = 0
            val partials = new ArrayBuffer[ColumnBatch](8)
            var partialRows: Int = 0
            var outFields: Vector[ColumnField] = Vector.empty
            var reservedBytes: Long = 0L

            private def updateReservation(): Unit =
              val outWidth = if outFields.nonEmpty then outFields.size else postFields.size
              val want =
                WideGroupSpill.retainedBytes(pendingRows, postFields.size) +
                  WideGroupSpill.retainedBytes(partialRows, outWidth)
              val delta = want - reservedBytes
              if delta > 0L then
                val _ = query.memory.reserve(delta)
                reservedBytes = want
              else if delta < 0L then
                val _ = query.memory.release(-delta)
                reservedBytes = want

            def releaseAll(): Unit =
              if reservedBytes > 0L then
                val _ = query.memory.release(reservedBytes)
                reservedBytes = 0L

            def alignChunk(inputs: Vector[WideInput], count: Int): ColumnBatch =
              val pool = if sp.projection.isEmpty then None else Some(nulls.at(count))
              val aligned = new Array[WideInput](schema.length)
              var i = 0
              while i < schema.length do
                val slot = schemaSlot(i)
                aligned(i) =
                  if slot >= 0 then inputs(slot)
                  else
                    pool match
                      case Some(arrays) => arrays.input(schema(i))
                      case None => WideInput.allNull(schema(i), count)
                i += 1
              WideBatch.encode(WideColumns(aligned.toVector))

            def addChunk(inputs: Vector[WideInput], count: Int): Unit =
              if count > 0 then
                val batch = alignChunk(inputs, count)
                val post =
                  if steps.isEmpty then batch
                  else NarrowPipeline.run(schema, batch, steps, 0, batch.length)._2
                if post.length > 0 then
                  pending += post
                  pendingRows += post.length
                  updateReservation()
                  if pendingRows >= FlushRows then flushPending()

            def flushPending(): Unit =
              if pending.nonEmpty then
                val (fields, partial) = fold(pending.toVector, postFields)
                if outFields.isEmpty then outFields = fields
                pending.clear()
                pendingRows = 0
                if partial.length > 0 then
                  partials += partial
                  partialRows += partial.length
                  if partials.size >= CollapseCount &&
                    (keys.isEmpty || partialRows <= MaxCollapseRows)
                  then collapsePartials()
                updateReservation()

            def collapsePartials(): Unit =
              if partials.size > 1 && outFields.nonEmpty then
                val merged = mergePartialBatches(partials.toVector, outFields, merge)
                partials.clear()
                partials += merged
                partialRows = merged.length
                updateReservation()

            def finish(): (Vector[ColumnField], Vector[ColumnBatch]) =
              flushPending()
              if partials.size > 1 && (keys.isEmpty || partialRows <= MaxCollapseRows) then
                collapsePartials()
              (outFields, partials.toVector)

          val workerResult =
            try
              sp.foldChunks(
                par,
                () => {
                  val acc = new WorkerAcc
                  val _ = trackedAccs.add(acc)
                  acc
                },
                (acc, inputs, count) => acc.addChunk(inputs, count),
              ).map { workerStates =>
                val _ = fusedRuns.incrementAndGet()
                workerStates.map(_.finish())
              }
            finally
              val it = trackedAccs.iterator()
              while it.hasNext do it.next().releaseAll()

          workerResult.map { finished =>
            val allPartials = finished.flatMap(_._2).filter(_.length > 0)
            val resolvedOut = finished.collectFirst { case (f, _) if f.nonEmpty => f }
            if keys.isEmpty then
              val (doneFields, doneBatch) =
                if allPartials.isEmpty then fold(Seq(ColumnSlices.empty(postFields)), postFields)
                else
                  val f = resolvedOut.getOrElse(
                    throw new IllegalStateException("fused ungrouped scan missing output schema"),
                  )
                  val merged =
                    if allPartials.size == 1 then
                      allPartials.headOption.getOrElse(ColumnSlices.empty(f))
                    else mergePartialBatches(allPartials, f, merge)
                  (f, merged)
              Seq(Partition(Seq(WideColumnExchange.ColumnSlice(doneFields, doneBatch))))
            else if allPartials.isEmpty then
              val (emptyFields, emptyBatch) = fold(Seq.empty, postFields)
              val width = math.max(query.conf.defaultPartitions, 1)
              Vector.fill(width)(
                Partition(Seq(WideColumnExchange.ColumnSlice(emptyFields, emptyBatch))),
              )
            else
              val f = resolvedOut.getOrElse(
                throw new IllegalStateException("fused keyed scan missing output schema"),
              )
              ColumnGroup.finishPartials(allPartials, f, keys, measures, query)
          }
      case _ => None

  private def eligible(
      fields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
  ): Boolean =
    val keysOk =
      keys.distinct.size == keys.size && keys.forall(LocalGroup.groups(fields, _))
    val measuresOk =
      if keys.isEmpty then measures.forall(m => ungroupedMergeable(fields, m))
      else measures.forall(m => LocalGroup.mergeable(fields, m))
    keysOk && measuresOk

  private def ungroupedMergeable(fields: Vector[ColumnField], measure: Measure): Boolean =
    LocalGroup.mergeable(fields, measure) || {
      val kind = fields.lift(measure.source).map(_.kind)
      measure match
        case Measure.Min(_) | Measure.Max(_) | Measure.Present(_) =>
          kind.exists {
            case ColumnKind.Date | ColumnKind.Timestamp | ColumnKind.Time => true
            case _ => false
          }
        case _ => false
    }

  private def mergePartialBatches(
      batches: Vector[ColumnBatch],
      fields: Vector[ColumnField],
      merge: LocalGroup.Merge,
  ): ColumnBatch =
    val (_, merged) =
      if merge.keys.isEmpty then
        WideUngrouped
          .aggregate(batches, fields, merge.measures)
          .orElse(WideGroup.listed(batches, fields, merge.keys, merge.measures))
          .getOrElse(WideGroupList.aggregate(batches, fields, merge.keys, merge.measures))
      else
        WideGroup
          .listed(batches, fields, merge.keys, merge.measures)
          .getOrElse(WideGroupList.aggregate(batches, fields, merge.keys, merge.measures))
    val columns = merged.columns.toVector.patch(merge.keys.size, Nil, 1)
    new ColumnBatch(columns.map(_.logicalType), columns, merged.length)
