package com.ewoodbury.scarlet.parquet.internal

import java.io.RandomAccessFile
import java.nio.file.Path
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}

import scala.util.control.NonFatal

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
      consume: (S, Vector[WideInput], Int, Int, Int) => Unit,
  ): Vector[S] =
    val indices = ParquetReaderInternal.projected(schema, projection)
    val bloomLeaf = ParquetGroupDecode.resolveBloomLeaf(schema, bloom, bloomColumn)
    val groupCount =
      val probe = new RandomAccessFile(path.toFile, "r")
      try
        val meta = ParquetMeta.readFooter(probe)
        ParquetReaderInternal.validate(meta.leaves, schema)
        meta.rowGroups.size
      finally probe.close()

    if groupCount == 0 then Vector.empty[S]
    else
      val workerCount = math.min(
        math.min(math.max(workers, 1), math.max(Runtime.getRuntime.availableProcessors, 1)),
        groupCount,
      )
      val nextClaim = new AtomicInteger(0)
      val stopping = new AtomicBoolean(false)
      val failure = new AtomicReference[Option[Throwable]](None)
      val results = new Array[AnyRef](workerCount)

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
          )
          opened.set(Some(reader))
          val state = newState()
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
                val arr = new Array[WideInput](columns.length)
                var i = 0
                while i < columns.length do
                  arr(i) = columns(i).toSelectedWideInput(sel, selCount)
                  i += 1
                consume(state, arr.toVector, selCount, group, chunk)

          var group = nextClaim.getAndIncrement()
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
            group = nextClaim.getAndIncrement()
          results(slot) = state.asInstanceOf[AnyRef]
        catch
          case NonFatal(error) =>
            val _ = failure.compareAndSet(None, Some(error))
            stopping.set(true)
        finally
          opened.get().foreach { reader =>
            try reader.close()
            catch case _: Exception => ()
          }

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
        threads.foreach { thread =>
          try thread.join()
          catch
            case _: InterruptedException =>
              stopping.set(true)
              Thread.currentThread().interrupt()
        }

      failure.get().foreach(throw _)
      (0 until workerCount).iterator
        .flatMap(slot => Option(results(slot)).map(_.asInstanceOf[S]))
        .toVector
