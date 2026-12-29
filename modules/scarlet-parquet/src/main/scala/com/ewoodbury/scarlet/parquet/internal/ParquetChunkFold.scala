package com.ewoodbury.scarlet.parquet.internal

import java.io.RandomAccessFile
import java.nio.file.Path
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * Parallel row-group chunk folder for [[ParquetReaderInternal.ParquetTable]]. Each decode worker
 * takes row groups from a [[GroupQueue]], prunes by statistics/dictionary, and streams surviving
 * 4096-row chunks straight into the caller's per-worker accumulator without materializing whole
 * row-group batches. When no group is left, it helps to read a large one: see [[SplitGroup]].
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
    val (groupCount, meta) =
      val probe = new RandomAccessFile(path.toFile, "r")
      try
        val meta = ParquetMeta.readFooter(probe)
        ParquetReaderInternal.validate(meta.leaves, schema)
        (meta.rowGroups.size, meta)
      finally probe.close()

    if groupCount == 0 then Vector.empty[S]
    else
      val columns = ParquetGroupDecode.readColumns(schema, indices, predicate, bloomLeaf)
      val pieces = SplitGroup.piecesOf(meta, columns)
      val room = ScanRoom.of(
        meta,
        columns,
        math.min(
          math.min(math.max(workers, 1), math.max(Runtime.getRuntime.availableProcessors, 1)),
          pieces.sum,
        ),
      )
      val workerCount = room.workers
      val queue = new GroupQueue(groupCount)
      val spares = new PageSpares
      val running = new AtomicInteger(workerCount)
      val stopping = new AtomicBoolean(false)
      val failure = new AtomicReference[Option[Throwable]](None)
      val results = new Array[AnyRef](workerCount)

      def stop(): Unit =
        stopping.set(true)
        queue.stop()

      @scala.annotation.nowarn(
        "id=E235",
      ) // The reader waits for this thread, so it must hear of any end.
      def runWorker(slot: Int): Unit =
        val opened = new AtomicReference[Option[ParquetFileReader]](None)
        try
          val file = new RandomAccessFile(path.toFile, "r")
          val meta = ParquetMeta.readFooter(file)
          val reader = new ParquetFileReader(
            path,
            file,
            meta,
            (_, _) => ParquetPages.note(),
            Some(spares),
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

          def passOf(group: Int, split: Option[SplitGroup]): GroupPass =
            ParquetChunkDecode.passOf(
              reader,
              group,
              schema,
              indices,
              predicate,
              bloom,
              bloomLeaf,
              consumer,
              compares,
              split,
            )

          def readPieces(split: SplitGroup): Unit =
            val pass = passOf(split.group, Some(split))
            var piece = split.take()
            while piece >= 0 && !stopping.get() do
              gather.begin(piece)
              pass.over(split.startOf(piece), split.startOf(piece + 1))
              if !stopping.get() then gather.flush()
              split.finish(piece)
              piece = split.take()
            pass.release()

          def readGroup(group: Int): Unit =
            val kept = reader.numRows(group) > 0L &&
              ParquetGroupDecode.kept(reader, group, schema, predicate)
            val split = pieces
              .lift(group)
              .filter(_ > 1 && kept)
              .map(new SplitGroup(group, reader.numRows(group).toInt, _))
            // What the check of the filter has read is not read again.
            split.foreach(shared =>
              columns.foreach { leaf =>
                val _ = shared.dictionary(leaf)(reader.cachedDictionary(group, leaf))
              },
            )
            queue.opened(split)
            split match
              case Some(shared) => readPieces(shared)
              case None if kept =>
                gather.begin(0)
                passOf(group, None).run()
                if !stopping.get() then gather.flush()
              case None => ()

          def claim(): GroupQueue.Work =
            if room.stays() then queue.take()
            else
              spares.shed()
              GroupQueue.Work.Done

          var going = true
          while going && !stopping.get() do
            CancellationToken.checkCurrent()
            claim() match
              case GroupQueue.Work.Open(group) => readGroup(group)
              case GroupQueue.Work.Help(split) => readPieces(split)
              case GroupQueue.Work.Done => going = false
          results(slot) = state.asInstanceOf[AnyRef]
        catch
          case error: Throwable =>
            val _ = failure.compareAndSet(None, Some(error))
            stop()
        finally
          opened.get().foreach { reader =>
            try reader.close()
            catch case _: Exception => ()
          }
          if running.decrementAndGet() == 0 then spares.close()

      if workerCount == 1 then runWorker(0)
      else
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
          joined(thread, () => stop()) || before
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
