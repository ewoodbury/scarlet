package com.ewoodbury.scarlet.parquet.internal

import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * Parallel row-group chunk folder for [[ParquetReaderInternal.ParquetTable]]. Each decode worker
 * claims row groups atomically, prunes by statistics/dictionary, and streams surviving 4096-row
 * chunks straight into the caller's per-worker accumulator without materializing whole row-group
 * batches.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Var",
    "org.wartremover.warts.SeqApply",
    "org.wartremover.warts.AsInstanceOf",
    "org.wartremover.warts.Any",
  ),
)
private[parquet] object ParquetChunkFold:

  /** Waits until `thread` ends. True when this thread was interrupted, after `stop` was called. */
  private def joined(thread: Thread, stop: () => Unit): Boolean =
    var interrupted = false
    while thread.isAlive do
      try thread.join()
      catch
        case _: InterruptedException =>
          interrupted = true
          stop()
    interrupted

  def foldChunks[S](
      files: ParquetFiles,
      projection: Option[Vector[String]],
      predicate: Option[TablePredicate],
      bloom: Option[ScanBloom],
      bloomColumn: Option[String],
      compares: Vector[ScanColumnCompare],
      workers: Int,
      newState: () => S,
      consume: (S, Vector[WideInput], ChunkSpan) => Boolean,
  ): Vector[S] =
    val schema = files.fields
    val indices = ParquetReaderInternal.projected(schema, projection)
    val bloomLeaf = ParquetGroupDecode.resolveBloomLeaf(schema, bloom, bloomColumn)
    val nested = ParquetGroupDecode.readsNested(schema, indices, predicate, compares)
    val scan = files.survey()
    try
      val groupCount = scan.groupCount
      if groupCount == 0 then Vector.empty[S]
      else
        val room = ScanRoom.of(
          scan.meta,
          ParquetGroupDecode.readColumns(schema, indices, predicate, bloomLeaf),
          math.min(
            math.min(math.max(workers, 1), math.max(Runtime.getRuntime.availableProcessors, 1)),
            groupCount,
          ),
        )
        val workerCount = room.workers
        val nextClaim = new AtomicInteger(0)
        val stopping = new AtomicBoolean(false)
        val failure = new AtomicReference[Option[Throwable]](None)
        val results = new Array[AnyRef](workerCount)

        @scala.annotation.nowarn(
          "id=E235",
        ) // The reader waits for this thread, so it must hear of any end.
        def runWorker(slot: Int): Unit =
          val groups = scan.reader((_, _) => ParquetPages.note())
          val held = new Reservation(MemoryScope.current)
          try
            val state = newState()
            val gather = new ChunkGather((columns, span) => consume(state, columns, span))
            val consumer = new DecodedChunkConsumer:
              override def onChunk(
                  columns: Array[ReusableChunk],
                  sel: Array[Int],
                  selCount: Int,
              ): Unit =
                onChunk(columns, sel, selCount, -1, -1)

              override def onChunk(
                  columns: Array[ReusableChunk],
                  sel: Array[Int],
                  selCount: Int,
                  group: Int,
                  chunk: Int,
              ): Unit =
                if !stopping.get() then
                  gather.add(columns, sel, selCount, groups.first + group, chunk)

            def claim(): Int = if room.stays() then nextClaim.getAndIncrement() else groupCount

            var group = claim()
            while group < groupCount && !stopping.get() do
              CancellationToken.checkCurrent()
              val reader = groups.of(group)
              val inFile = group - groups.first
              if nested then
                ParquetGroupDecode
                  .batchFor(
                    reader,
                    inFile,
                    schema,
                    indices,
                    predicate,
                    bloom,
                    bloomColumn,
                    compares,
                  )
                  .foreach { batch =>
                    held.set(WideArrays.bytes(batch))
                    val columns = batch.map(_.toColumn)
                    val rows = columns.headOption.fold(0)(_.length)
                    var from = 0
                    while from < rows && !stopping.get() do
                      CancellationToken.checkCurrent()
                      val size = math.min(ParquetChunkDecode.ChunkSize, rows - from)
                      val at = from / ParquetChunkDecode.ChunkSize
                      val window = Array.range(from, from + size)
                      val _ = consume(
                        state,
                        columns.map(column => WideInput.of(column.copyRows(window, size))),
                        ChunkSpan(size, group, at, at),
                      )
                      from += size
                    held.set(0L)
                  }
              else if ParquetGroupDecode.kept(reader, inFile, schema, predicate) then
                ParquetChunkDecode.decodeChunks(
                  reader,
                  inFile,
                  schema,
                  indices,
                  predicate,
                  bloom,
                  bloomLeaf,
                  consumer,
                  compares,
                )
              if !stopping.get() then gather.flush()
              group = claim()
            results(slot) = state.asInstanceOf[AnyRef]
          catch
            case error: Throwable =>
              val _ = failure.compareAndSet(None, Some(error))
              stopping.set(true)
          finally
            held.close()
            try groups.close()
            catch case _: Exception => ()

        if workerCount == 1 then runWorker(0)
        else
          scan.close()
          val snapshot = WorkerLocals.snapshot()
          val threads = (0 until workerCount).map { slot =>
            val thread = new Thread(
              () => WorkerLocals.using(snapshot)(runWorker(slot)),
              s"scarlet-parquet-fused-$slot",
            )
            thread.setDaemon(true)
            thread.start()
            thread
          }
          // The workers write into states that the caller closes, so all of them end first.
          val interrupted = threads.foldLeft(false) { (before, thread) =>
            joined(thread, () => stopping.set(true)) || before
          }
          if interrupted then
            Thread.currentThread().interrupt()
            val _ = failure.compareAndSet(
              None,
              Some(new ScarletCancellationException("the thread of the query was interrupted")),
            )

        failure.get().foreach(throw _)
        (0 until workerCount).iterator
          .flatMap(slot => Option(results(slot)).map(_.asInstanceOf[S]))
          .toVector
    finally scan.close()
