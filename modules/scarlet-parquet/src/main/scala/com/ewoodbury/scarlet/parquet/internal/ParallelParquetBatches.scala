package com.ewoodbury.scarlet.parquet.internal

import java.util.HashMap
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}
import java.util.concurrent.locks.ReentrantLock

import scala.annotation.tailrec
import scala.jdk.CollectionConverters.*

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * The parallel chunked Parquet read: row groups decoded by worker threads, each with its own file
 * handle and reader, emitted in file order. A worker decodes group `g` only while
 * `g < nextExpected + 2 * workers`, so at most `2 * workers` groups are decoded or in flight and
 * not yet emitted or skipped. Pruning, predicate filtering, and page masks go through
 * [[ParquetGroupDecode]], identical to the sequential iterator. A decode failure in any group
 * fails the read with that error once the groups before it are delivered, and [[close]] stops
 * every worker and closes every handle. Workers start lazily on the first read, so opening a
 * cursor never decodes.
 *
 * A pushed `limit` reserves each claimed group's row count before decoding it, so no group
 * starting past the limit is decoded: a `limit 1` read never touches a corrupt later group. A
 * batch that decodes fewer rows than its group (a pushed predicate) releases the difference, so
 * the next group may still be claimed.
 *
 * Decoding ahead is a help, not a need. A group that finds no memory waits until it is the next
 * one to deliver and no other is being decoded, and is then decoded once more. Only when that
 * finds no memory either does the read fail. Under a memory limit, what is decoded ahead also
 * stays within a quarter of it, so that the rest is left for whoever reads the rows.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.Null"))
private[parquet] final class ParallelParquetBatches private[parquet] (
    files: ParquetFiles,
    indices: Vector[Int],
    predicate: Option[TablePredicate],
    workers: Int,
    onDecode: (Int, Int) => Unit = (_, _) => (),
    bloom: Option[ScanBloom] = None,
    bloomColumn: Option[String] = None,
    compares: Vector[ScanColumnCompare] = Vector.empty,
    limit: Option[Long] = None,
    onWorker: Int => Unit = _ => (),
) extends Iterator[Vector[WideInput]]
    with AutoCloseable:

  /** The longest wait of a reader that nobody woke. */
  private val WakeNanos: Long = 100_000_000L

  private def schema: Vector[ColumnField] = files.fields

  private enum Step:
    case Ready, End, Skipped, Wait, Closed
    case Fail(error: Throwable)

  private val lock = new ReentrantLock()
  private val changed = lock.newCondition()
  private val arrived = new HashMap[Int, Option[Vector[WideInput]]]()
  private val nextClaim = new AtomicInteger(0)
  private val stopping = new AtomicBoolean(false)
  private val closedFlag = new AtomicBoolean(false)
  private val started = new AtomicBoolean(false)
  // The failure of the earliest group. Each worker brings its own holder, which is made before the
  // worker starts, so that one without memory can still say that it failed.
  private val failure = new AtomicReference[WorkerFailure]()
  private val threads = new AtomicReference[Vector[Thread]](Vector.empty)
  private val groupCount = new AtomicInteger(-1)
  private val nextExpected = new AtomicInteger(0)
  private val dones = new AtomicInteger(0)
  // Row counts by group, from the footer probe in `start`; guarded by `lock` once set.
  private val groupRows = new AtomicReference[Array[Long]](Array.empty)
  // Rows reserved by claimed groups, and groups claimed but not yet arrived or failed.
  // Both are guarded by `lock`.
  private var reservedRows: Long = 0L
  private var inFlight: Int = 0
  // Those of them that found no memory and wait for their turn; guarded by `lock`.
  private var refused: Int = 0
  // Whether the reader of this has come back for the next group, so that it is done with the rows
  // of the one before; guarded by `lock`.
  private var asked: Boolean = false
  private val limitReached = new AtomicBoolean(false)
  // The memory budget, captured on the consumer thread in `start`.
  private val memoryLimit = new AtomicReference[Option[Long]](None)
  private val exhausted = new AtomicBoolean(false)
  private val room = new AtomicReference[Option[ScanRoom]](None)
  // The groups in [[arrived]], which are reserved until the reader of this takes them.
  private val sizes = new HashMap[Int, Long]()
  private val waiting = new AtomicReference(new Reservation(None))
  // Their bytes, and those of the largest group so far, at first a guess from the footer. Both are
  // guarded by `lock`.
  private var aheadBytes: Long = 0L
  private var largest: Long = 1L

  private def running: Int = room.get().fold(workers)(_.workers)

  def hasNext: Boolean =
    if exhausted.get() then false
    else if closedFlag.get() then throw new IllegalStateException("the batch iterator is closed")
    else
      start()
      advance()

  @tailrec
  private def advance(): Boolean =
    lock.lock()
    val step =
      try decide()
      finally lock.unlock()
    step match
      case Step.Ready => true
      case Step.End =>
        close()
        false
      case Step.Skipped => advance()
      case Step.Wait =>
        awaitChange()
        advance()
      case Step.Fail(error) =>
        close()
        throw error
      case Step.Closed => throw new IllegalStateException("the batch iterator is closed")

  /** Called with [[lock]] held. */
  private def decide(): Step =
    val expected = nextExpected.get()
    if arrived.containsKey(expected) then
      arrived.get(expected) match
        case Some(_) => Step.Ready
        case None =>
          arrived.remove(expected)
          release(expected)
          Step.Skipped
    else if closedFlag.get() then Step.Closed
    else
      val finished = dones.get() >= running
      failure.get() match
        case failed: WorkerFailure if expected >= failed.group || finished =>
          Step.Fail(failed.error)
        case _ =>
          if finished && expected >= groupCount.get() then
            exhausted.set(true)
            Step.End
          else if finished && limitReached.get() then
            // Every worker stopped claiming once the reserved rows covered the limit,
            // and no group is in flight, so no more batches will arrive.
            exhausted.set(true)
            Step.End
          else if finished then
            throw new IllegalStateException(s"row group $expected was not delivered")
          else Step.Wait

  /** Called with [[lock]] held: the consumer is done with `expected`, so the window moves. */
  private def release(expected: Int): Unit =
    nextExpected.set(expected + 1)
    asked = false
    changed.signalAll()

  private def awaitChange(): Unit =
    lock.lock()
    if !asked then
      asked = true
      if refused > 0 then changed.signalAll()
    // The wait has an end, as a worker without memory may not be able to wake this thread.
    try if !settled() then { val _ = changed.awaitNanos(WakeNanos) }
    catch
      case _: InterruptedException =>
        Thread.currentThread().interrupt()
        if closedFlag.get() then throw new IllegalStateException("the batch iterator is closed")
    finally lock.unlock()

  /** Called with [[lock]] held: whether [[decide]] would not wait. */
  private def settled(): Boolean =
    val expected = nextExpected.get()
    arrived.containsKey(expected) || closedFlag.get() || dones.get() >= running ||
    failedBy(expected)

  private def failedBy(group: Int): Boolean =
    Option(failure.get()).exists(failed => group >= failed.group)

  def next(): Vector[WideInput] =
    if !hasNext then throw new NoSuchElementException("no more batches")
    lock.lock()
    try
      val expected = nextExpected.get()
      arrived.remove(expected) match
        case Some(batch) =>
          val size = Option(sizes.remove(expected)).getOrElse(0L)
          aheadBytes -= size
          waiting.get().add(-size)
          release(expected)
          batch
        case None => throw new NoSuchElementException("no more batches")
    finally lock.unlock()

  def close(): Unit =
    if closedFlag.compareAndSet(false, true) then
      stop()
      val running = threads.get()
      running.foreach(_.interrupt())
      running.foreach { thread =>
        try thread.join(2000L)
        catch case _: InterruptedException => Thread.currentThread().interrupt()
      }
      lock.lock()
      try
        arrived.clear()
        sizes.clear()
        waiting.get().close()
      finally lock.unlock()

  private def stop(): Unit =
    stopping.set(true)
    lock.lock()
    try changed.signalAll()
    finally lock.unlock()

  private def start(): Unit =
    if started.compareAndSet(false, true) && !closedFlag.get() then
      // Capture the memory limit on the consumer thread: workers are new threads, where
      // QueryOptions.current is not bound.
      // Capture the memory limit on the consumer thread: workers are new threads, where
      // QueryOptions.current is not bound.
      memoryLimit.set(QueryOptions.current.memoryLimitBytes)
      waiting.set(new Reservation(MemoryScope.current))
      val scan = files.survey()
      try
        val meta = scan.meta
        val leaf = ParquetGroupDecode.resolveBloomLeaf(schema, bloom, bloomColumn)
        val columns = ParquetGroupDecode.readColumns(schema, indices, predicate, leaf)
        val wanted = memoryLimit.get() match
          case Some(max) =>
            val perGroup = math.max(
              1L,
              meta.rowGroups.iterator
                .map(group => group.numRows * indices.size.toLong * 16L + 64L)
                .foldLeft(1L)(math.max),
            )
            largest = perGroup
            val byLimit = math.max(1L, max / (2L * perGroup)).toInt
            math.min(workers, byLimit)
          case None => workers
        room.set(Some(ScanRoom.of(meta, columns, wanted, whole = true)))
        groupCount.set(scan.groupCount)
        groupRows.set(meta.rowGroups.map(_.numRows).toArray)
      finally scan.close()
      val snapshot = WorkerLocals.snapshot()
      val made = (0 until running).toVector.map { worker =>
        val failed = new WorkerFailure
        val thread = new Thread(
          () => runWorker(scan, snapshot, worker, failed),
          s"scarlet-parquet-decode-$worker",
        )
        thread.setDaemon(true)
        thread
      }
      threads.set(made)
      val live = new AtomicInteger(0)
      try
        made.foreach { thread =>
          thread.start()
          live.incrementAndGet()
        }
      finally if live.get() < made.length then close()

  @scala.annotation.nowarn(
    "id=E235",
  ) // The reader waits for this thread, so it must hear of any end.
  private def runWorker(
      scan: ParquetScan,
      snapshot: WorkerSnapshot,
      worker: Int,
      failed: WorkerFailure,
  ): Unit =
    try
      onWorker(worker)
      WorkerLocals.using(snapshot)(decodeAll(scan, failed))
    catch
      case _: InterruptedException =>
        Thread.currentThread().interrupt()
      case error: Throwable =>
        // Opening or footer failures happen before this worker claims a group;
        // decode failures are recorded by `decodeOne`, which releases its claim.
        note(nextClaim.get(), error, failed)
    finally
      // Counted without the lock, which a thread without memory may not get.
      dones.incrementAndGet()
      wake()

  private def decodeAll(scan: ParquetScan, failed: WorkerFailure): Unit =
    val groups = scan.reader { (group, column) =>
      ParquetPages.note()
      onDecode(group, column)
    }
    try decodeLoop(groups, failed)
    finally
      try groups.close()
      catch case _: Exception => ()

  @tailrec
  private def decodeLoop(groups: ParquetScan.Groups, failed: WorkerFailure): Unit =
    claim() match
      case Some(group) =>
        decodeOne(groups, group, failed)
        decodeLoop(groups, failed)
      case None => ()

  /**
   * Claims the next group, reserving its row count against `limit` and waiting until it is inside
   * the prefetch window. `None` when the file is exhausted, the read is stopping, the room is
   * exhausted, an earlier group failed, or the reserved rows already cover the limit and nothing
   * is in flight to release any.
   */
  private def claim(): Option[Int] =
    lock.lock()
    try
      @tailrec
      def waitFor(): Option[Int] =
        if stopping.get() || Thread.currentThread().isInterrupted then None
        else if !room.get().forall(_.stays()) then None
        else if nextClaim.get() >= groupCount.get() then None
        else if failedBy(nextClaim.get()) then None
        else if limit.exists(limit => limit == 0L || (reservedRows >= limit && inFlight == 0)) then
          limitReached.set(true)
          None
        else if limit.exists(limit => reservedRows >= limit) then
          try changed.await()
          catch
            case _: InterruptedException =>
              Thread.currentThread().interrupt()
          waitFor()
        else if refused > 0 || nextClaim.get() >= nextExpected.get() + 2 * running || crowded()
        then
          try changed.await()
          catch
            case _: InterruptedException =>
              Thread.currentThread().interrupt()
          waitFor()
        else
          val group = nextClaim.getAndIncrement()
          reservedRows += groupRows.get()(group)
          inFlight += 1
          Some(group)
      waitFor()
    finally lock.unlock()

  /**
   * Called with [[lock]] held: whether one more group would be too much to decode ahead under the
   * memory limit. The group that is delivered next is never ahead.
   */
  private def crowded(): Boolean =
    nextClaim.get() > nextExpected.get() && memoryLimit.get().exists { max =>
      aheadBytes + (inFlight + 1L) * largest > max / 4L
    }

  @scala.annotation.nowarn(
    "id=E235",
  ) // The reader waits for this thread, so it must hear of any end.
  private def decodeOne(groups: ParquetScan.Groups, group: Int, failed: WorkerFailure): Unit =
    try
      def decoded(): Option[Vector[WideInput]] =
        ParquetGroupDecode.batchFor(
          groups.of(group),
          group - groups.first,
          schema,
          indices,
          predicate,
          bloom,
          bloomColumn,
          compares,
        )
      val batch =
        try decoded()
        catch case _: MemoryLimitExceededException if hasTurn(group) => decoded()
      lock.lock()
      val overLimit =
        try
          val estimate = retainedArrived() + retainedBytes(batch)
          val size = if closedFlag.get() then 0L else batch.fold(0L)(WideArrays.bytes)
          // Before anything else changes, as it may be refused.
          if !memoryLimit.get().exists(estimate > _) then hold(group, size)
          memoryLimit.get() match
            case Some(max) if estimate > max =>
              inFlight -= 1
              releaseReservation(group, 0L)
              changed.signalAll()
              Some(new MemoryLimitExceededException(max, estimate))
            case _ =>
              inFlight -= 1
              releaseReservation(
                group,
                batch
                  .map(inputs => inputs.headOption.map(_.length).getOrElse(0))
                  .getOrElse(0)
                  .toLong,
              )
              // After a close nobody takes the group.
              if closedFlag.get() then waiting.get().close()
              else
                sizes.put(group, size)
                aheadBytes += size
                largest = math.max(largest, size)
                arrived.put(group, batch)
                changed.signalAll()
              None
        finally lock.unlock()
      overLimit.foreach(error => note(group, error, failed))
    catch
      case error: InterruptedException => throw error
      case error: Throwable =>
        note(group, error, failed)
        lock.lock()
        try
          inFlight -= 1
          releaseReservation(group, 0L)
          changed.signalAll()
        finally lock.unlock()

  /** Called with [[lock]] held: reserves `bytes` for a decoded group, if need be at its turn. */
  private def hold(group: Int, bytes: Long): Unit =
    try waiting.get().add(bytes)
    catch case _: MemoryLimitExceededException if hasTurn(group) => waiting.get().add(bytes)

  /**
   * Waits until `group` is the next one to deliver, the reader is done with the one before, and no
   * other is being decoded. False when the read ends before that.
   */
  private def hasTurn(group: Int): Boolean =
    lock.lock()
    try
      refused += 1
      changed.signalAll()
      def ended = stopping.get() || closedFlag.get() || failedBy(group)
      def early = nextExpected.get() < group || !asked || inFlight > refused
      while !ended && early do changed.await()
      refused -= 1
      changed.signalAll()
      !ended
    finally lock.unlock()

  /** Called with [[lock]] held: gives back the rows a finished group did not deliver. */
  private def releaseReservation(group: Int, delivered: Long): Unit =
    reservedRows -= groupRows.get()(group) - delivered

  /** Retained estimate for one decoded group: 16 bytes per row of each input, plus a header. */
  private def retainedBytes(batch: Option[Vector[WideInput]]): Long =
    batch match
      case Some(inputs) => inputs.foldLeft(64L)((acc, input) => acc + input.length.toLong * 16L)
      case None => 0L

  /** Retained estimate for the decoded groups held in [[arrived]]. Called with [[lock]] held. */
  private def retainedArrived(): Long =
    arrived.values().asScala.foldLeft(0L)((acc, batch) => acc + retainedBytes(batch))

  /**
   * Records the failure of `group`, so that the groups before it are still delivered first. It
   * makes no object and takes no lock, as either can fail in a thread without memory. The first
   * failure of a worker is the one that counts.
   */
  private def note(group: Int, error: Throwable, failed: WorkerFailure): Unit =
    @tailrec
    def record(): Unit =
      val current = failure.get()
      if (current == null || group < current.group) && !failure.compareAndSet(current, failed)
      then record()
    stopping.set(true)
    if failed.error == null then
      failed.group = group
      failed.error = error
      record()
    wake()

  @scala.annotation.nowarn("id=E235") // The reader looks again by itself after [[WakeNanos]].
  private def wake(): Unit =
    try
      lock.lock()
      try changed.signalAll()
      finally lock.unlock()
    catch case _: Throwable => ()

/** Where a worker writes its failure. It is written before it is shared, and once. */
@SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.Null"))
private[parquet] final class WorkerFailure:
  var group: Int = 0
  var error: Throwable = null
