package com.ewoodbury.scarlet.parquet.internal

import java.io.RandomAccessFile
import java.nio.file.Path
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}

import scala.util.control.NonFatal

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{WideInput, WorkerLocals}

/**
 * The parallel chunked Parquet read: row groups decoded by worker threads, each with its own file
 * handle and reader, emitted in file order through a bounded prefetch queue so a slow consumer
 * cannot let decoded groups pile up. Pruning, predicate filtering, and page masks go through
 * [[ParquetGroupDecode]], identical to the sequential iterator. A decode failure in any group
 * fails the read with that error once the groups before it are delivered, and [[close]] stops
 * every worker and closes every handle. Workers start lazily on the first read, so opening a
 * cursor never decodes.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[parquet] final class ParallelParquetBatches private[parquet] (
    path: Path,
    schema: Vector[ColumnField],
    indices: Vector[Int],
    predicate: Option[TablePredicate],
    workers: Int,
    onDecode: (Int, Int) => Unit = (_, _) => (),
) extends Iterator[Vector[WideInput]]
    with AutoCloseable:

  private val queue = new LinkedBlockingQueue[Delivery](2 * workers)
  private val nextClaim = new AtomicInteger(0)
  private val stopping = new AtomicBoolean(false)
  private val closedFlag = new AtomicBoolean(false)
  private val started = new AtomicBoolean(false)
  private val failure = new AtomicReference[Option[(Int, Throwable)]](None)
  private var threads: Vector[Thread] = Vector.empty
  private var groupCount = -1
  private var nextExpected = 0
  private var arrived: Map[Int, Option[Vector[WideInput]]] = Map.empty
  private var dones = 0
  private var exhausted = false

  private sealed trait Delivery
  private final case class Group(group: Int, batch: Option[Vector[WideInput]]) extends Delivery
  private case object Done extends Delivery

  def hasNext: Boolean =
    if closedFlag.get() && !exhausted then
      throw new IllegalStateException("the batch iterator is closed")
    start()
    var ready = false
    while !ready && !exhausted do
      arrived.get(nextExpected) match
        case Some(Some(_)) => ready = true
        case Some(None) =>
          arrived -= nextExpected
          nextExpected += 1
        case None =>
          failure.get() match
            case Some((failedAt, error)) if nextExpected >= failedAt =>
              close()
              throw error
            case _ =>
              if dones >= workers && nextExpected >= groupCount then
                exhausted = true
                close()
              else
                try
                  queue.take() match
                    case Group(group, batch) => arrived += group -> batch
                    case Done => dones += 1
                catch
                  case _: InterruptedException =>
                    Thread.currentThread().interrupt()
                    if closedFlag.get() then
                      throw new IllegalStateException("the batch iterator is closed")
    ready

  def next(): Vector[WideInput] =
    if !hasNext then throw new NoSuchElementException("no more batches")
    arrived.get(nextExpected) match
      case Some(Some(batch)) =>
        arrived -= nextExpected
        nextExpected += 1
        batch
      case _ => throw new NoSuchElementException("no more batches")

  def close(): Unit =
    if closedFlag.compareAndSet(false, true) then
      stopping.set(true)
      threads.foreach(_.interrupt())
      threads.foreach { thread =>
        try thread.join(2000L)
        catch case _: InterruptedException => Thread.currentThread().interrupt()
      }

  private def start(): Unit =
    if started.compareAndSet(false, true) && !closedFlag.get() then
      val probe = new RandomAccessFile(path.toFile, "r")
      try
        groupCount = ParquetMeta.readFooter(probe).rowGroups.size
      finally probe.close()
      val snapshot = WorkerLocals.snapshot()
      threads = (0 until workers).toVector.map { worker =>
        val thread = new Thread(
          () => WorkerLocals.using(snapshot)(runWorker()),
          s"scarlet-parquet-decode-$worker",
        )
        thread.setDaemon(true)
        thread.start()
        thread
      }

  private def runWorker(): Unit =
    var reader: Option[ParquetFileReader] = None
    try
      val file = new RandomAccessFile(path.toFile, "r")
      val meta = ParquetMeta.readFooter(file)
      val noted = (group: Int, column: Int) =>
        ParquetPages.note()
        onDecode(group, column)
      reader = Some(new ParquetFileReader(path, file, meta, noted))
      var keepGoing = true
      while keepGoing && !stopping.get() do
        val group = nextClaim.getAndIncrement()
        if group >= groupCount then keepGoing = false
        else
          val batch =
            try ParquetGroupDecode.batchFor(reader.get, group, schema, indices, predicate)
            catch
              case NonFatal(error) =>
                failure.compareAndSet(None, Some((group, error)))
                stopping.set(true)
                keepGoing = false
                None
          if keepGoing then queue.put(Group(group, batch))
    catch
      case _: InterruptedException =>
        Thread.currentThread().interrupt()
      case NonFatal(error) =>
        failure.compareAndSet(None, Some((nextClaim.get(), error)))
        stopping.set(true)
    finally
      reader.foreach { opened =>
        try opened.close()
        catch case _: Exception => ()
      }
      if stopping.get() then { val _ = queue.offer(Done) }
      else
        try queue.put(Done)
        catch case _: InterruptedException => Thread.currentThread().interrupt()
