package com.ewoodbury.scarlet.execution

import scala.collection.mutable.ArrayBuffer

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.MemoryLimitExceededException
import com.ewoodbury.scarlet.core.internal.{SortKey, WindowCall, WindowFrame}

/**
 * Windows over rows that do not fit in memory. The rows are sorted through files. Most calls then
 * run over the sorted rows as they come, with [[WindowStream]], so a partition may be any size.
 * The others take a few whole partitions at a time, and the largest one has to fit in memory. The
 * rows and their order are those of [[ColumnWindow]] in memory.
 */
@SuppressWarnings(
  Array("org.wartremover.warts.Var", "org.wartremover.warts.MutableDataStructures"),
)
private[execution] object WindowSpill:

  /** Rows that are ranked at once at least, when there are partitions enough. */
  private val LeastRows = 65536

  def rank(
      input: Vector[ColumnBatch],
      partitions: Vector[Int],
      keys: Vector[SortKey],
      calls: Vector[WindowCall],
      frame: WindowFrame,
      query: QueryContext,
  ): Vector[ColumnBatch] =
    val order = orderOf(partitions, keys)
    def sorted(emit: ColumnBatch => Unit): Unit =
      if order.nonEmpty then SortSpill.each(input, order, query)(emit)
      else
        input.foreach { batch =>
          ColumnBatches.slice(batch, SpillParts.SliceRows).foreach { slice =>
            query.token.foreach(_.throwIfCancelled())
            emit(slice)
          }
        }
    val schema = input.headOption.fold(IndexedSeq.empty)(_.schema)
    overSorted(schema, sorted, partitions, keys, calls, frame, query)(identity)

  /** The order that the rows of a window are needed in. */
  def orderOf(partitions: Vector[Int], keys: Vector[SortKey]): Vector[SortKey] =
    partitions.map(SortKey(_, descending = false)) ++ keys

  /**
   * What `wanted` keeps of the windows over rows that `sorted` gives in order. Without an order it
   * is asked twice.
   */
  def overSorted(
      schema: IndexedSeq[LogicalType],
      sorted: (ColumnBatch => Unit) => Unit,
      partitions: Vector[Int],
      keys: Vector[SortKey],
      calls: Vector[WindowCall],
      frame: WindowFrame,
      query: QueryContext,
  )(wanted: ColumnBatch => ColumnBatch): Vector[ColumnBatch] =
    val results = new SpilledRows(query)
    def keep(batch: ColumnBatch): Unit =
      val kept = wanted(batch)
      if kept.length > 0 then results.add(kept)
    try
      WindowStream.refusal(calls, frame) match
        case Some(reason) =>
          val whole = new WholePartitions(partitions, reason, query)(
            WideWindow.rankSorted(_, partitions, keys, calls, frame),
            keep,
          )
          try
            sorted(whole.add)
            whole.finish()
          finally whole.close()
        case None =>
          val stream = new WindowStream(partitions, keys, calls, frame)
          if !stream.twice then sorted(stream.add(_)(keep))
          else if orderOf(partitions, keys).isEmpty then
            sorted(stream.scan)
            stream.endScan()
            sorted(stream.add(_)(keep))
          else again(schema, sorted, stream, keep, query)
          stream.finish(keep)
      results.batches
    finally results.close()

  /** Writes the sorted rows while they are scanned, and reads them back for the results. */
  private def again(
      schema: IndexedSeq[LogicalType],
      sorted: (ColumnBatch => Unit) => Unit,
      stream: WindowStream,
      keep: ColumnBatch => Unit,
      query: QueryContext,
  ): Unit =
    val conf = query.conf
    SpillStore.withSpill(conf) { store =>
      val writer = store.openPacked(schema)
      val file = SpillPublish.using("window") {
        try
          sorted { batch =>
            stream.scan(batch)
            writer.write(batch)
          }
          writer.finish()
        finally writer.close()
      }
      stream.endScan()
      file.foreach { file =>
        query.metrics.spillPublished(file.size)
        val batches = file.batches()
        try
          batches.foreach { batch =>
            query.token.foreach(_.throwIfCancelled())
            stream.add(batch)(keep)
          }
        finally batches.close()
      }
    }

  /** Collects sorted rows until they end with a whole partition, and ranks them together. */
  private final class WholePartitions(
      partitions: Vector[Int],
      reason: String,
      query: QueryContext,
  )(
      rank: Vector[ColumnBatch] => ColumnBatch,
      out: ColumnBatch => Unit,
  ) extends AutoCloseable:
    private val cuts = new WindowStream.Cuts(partitions)
    private val held = new ArrayBuffer[ColumnBatch]
    private val bytes = new HeldBytes
    private val reserved = new SpillReservation(query.memory)
    private var rows = 0L

    def add(batch: ColumnBatch): Unit =
      val cut = cuts.last(batch)
      if cut < 0 || rows + cut < LeastRows then hold(batch)
      else
        if cut > 0 then hold(ColumnBatches.copyRange(batch, 0, cut))
        finish()
        hold(ColumnBatches.copyRange(batch, cut, batch.length - cut))

    private def hold(batch: ColumnBatch): Unit =
      held += batch
      bytes.add(batch)
      rows += batch.length
      // The rows, one batch of them all, the sorted ones and the results.
      try reserved.set(4L * bytes.total)
      catch
        case refused: MemoryLimitExceededException =>
          throw MemoryLimitExceededException.of(
            refused.limitBytes,
            refused.observedBytes,
            s"${refused.getMessage}. A window partition of $rows rows or more has to fit in " +
              s"memory for $reason",
          )

    def finish(): Unit =
      if held.nonEmpty then
        out(rank(held.toVector))
        clear()

    private def clear(): Unit =
      held.clear()
      bytes.clear()
      rows = 0L
      reserved.set(0L)

    def close(): Unit =
      clear()
      reserved.close()
