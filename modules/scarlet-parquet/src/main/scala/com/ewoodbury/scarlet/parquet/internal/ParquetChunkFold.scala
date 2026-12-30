package com.ewoodbury.scarlet.parquet.internal

import java.io.RandomAccessFile
import java.nio.file.Path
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
      path: Path,
      schema: Vector[ColumnField],
      projection: Option[Vector[String]],
      predicate: Option[TablePredicate],
      bloom: Option[ScanBloom],
      bloomColumn: Option[String],
      compares: Vector[ScanColumnCompare],
      workers: Int,
      newState: () => S,
      consume: (S, Vector[WideInput], ChunkSpan) => Boolean,
  ): Vector[S] =
    val indices = ParquetReaderInternal.projected(schema, projection)
    val bloomLeaf = ParquetGroupDecode.resolveBloomLeaf(schema, bloom, bloomColumn)
    val probe = new RandomAccessFile(path.toFile, "r")
    // A worker that reads through `probe` closes it too, and closing a file twice does nothing.
    try
      val meta = ParquetMeta.readFooter(probe)
      ParquetReaderInternal.validate(meta.leaves, schema)
      val groupCount = meta.rowGroups.size
      if groupCount == 0 then Vector.empty[S]
      else
        val room = ScanRoom.of(
          meta,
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
        def runWorker(slot: Int, own: Option[RandomAccessFile]): Unit =
          val opened = new AtomicReference[Option[ParquetFileReader]](None)
          try
            val file = own.getOrElse(new RandomAccessFile(path.toFile, "r"))
            val reader = new ParquetFileReader(
              path,
              file,
              if own.isDefined then meta else ParquetMeta.readFooter(file),
              (_, _) => ParquetPages.note(),
            )
            opened.set(Some(reader))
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
                if !stopping.get() then gather.add(columns, sel, selCount, group, chunk)

            def claim(): Int = if room.stays() then nextClaim.getAndIncrement() else groupCount

            var group = claim()
            while group < groupCount && !stopping.get() do
              CancellationToken.checkCurrent()
              if ParquetGroupDecode.kept(reader, group, schema, predicate) then
                ParquetChunkDecode.decodeChunks(
                  reader,
                  group,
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
            opened.get().foreach { reader =>
              try reader.close()
              catch case _: Exception => ()
            }

        if workerCount == 1 then runWorker(0, Some(probe))
        else
          probe.close()
          val snapshot = WorkerLocals.snapshot()
          val threads = (0 until workerCount).map { slot =>
            val thread = new Thread(
              () => WorkerLocals.using(snapshot)(runWorker(slot, None)),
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
    finally probe.close()
