package com.ewoodbury.scarlet.columnar.internal

import java.util.concurrent.*
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}

import scala.annotation.tailrec

import com.ewoodbury.scarlet.core.CancellationToken
import com.ewoodbury.scarlet.core.internal.Check.require
import com.ewoodbury.scarlet.core.internal.{
  MorselExecutor,
  MorselExecutors,
  MorselPoolClosed,
  WorkerLocals,
}

/**
 * Runs morsels on an owned `ForkJoinPool`. Each parallel dispatch queues one index per morsel,
 * striped across `min(parallelism, morsels.length)` deques, and submits one pool task per deque. A
 * task takes indexes from its own deque and steals from the tails of the others, so one long
 * morsel does not keep the rest of that deque behind it. The dispatch waits on its own latch.
 *
 * The process-wide [[MorselScheduler]] object methods use a compatibility instance sized once from
 * `threadPoolSize` at first parallel dispatch, or the executor bound by [[MorselScheduler.using]]
 * (the query's pool, during `lower` / `try*`). A later change to that setting does not resize an
 * already created pool. Production callers pass the same value as `parallelism`.
 *
 * Owned instances are created with an explicit size and can be shut down. Compatibility workers
 * are daemon threads named `scarlet-morsel-$id`. An owned instance may use non-daemon workers and
 * a chosen name prefix so a test can see a leak after [[close]].
 *
 * Two dispatches may run at once on the same pool. They share the workers and nothing else: each
 * has its own deques, result slots, failure, and thread ids. A dispatch does not take a
 * process-wide lock.
 *
 * Re-entrancy: a dispatch whose caller is already a worker of *this* pool runs inline on that
 * worker, in morsel order. It does not submit, and it does not wait for a free worker. Work sent
 * to a different pool is submitted there and may block the caller; that is why the row
 * `com.ewoodbury.scarlet.runtime.local.LocalTaskScheduler` pool stays separate from this one.
 * [[mapByThread]] reports id 0 for every morsel of a nested inline dispatch. Those morsels share
 * the outer morsel's thread locals.
 *
 * A thread-local runtime set on the submitting thread is installed on each worker for the body of
 * that task, then restored.
 *
 * Results line up with `morsels`. A worker failure, including an `Error`, fails the call with that
 * throwable. The dispatch is marked stopped before the throwable is stored, and the store is a
 * `compareAndSet` of the throwable itself, so recording allocates nothing. The first one wins, and
 * the other workers stop taking morsels once the dispatch is stopped. Each dispatch entry and each
 * morsel is a cancellation checkpoint: a fired [[com.ewoodbury.scarlet.core.CancellationToken]]
 * fails the dispatch before the next morsel starts. `parallelism` of 1 or below, or a single
 * morsel, runs on the calling thread and does not touch the pool. Each morsel handed to a worker
 * counts as one visit on the installed [[ColumnMetrics]] sink.
 *
 * [[mapByThread]] ids run from 0 until `min(parallelism, morsels.length)`. A pool thread records
 * its id on the dispatch's `Thread -> id` map the first time it takes a slot, and keeps that id
 * for every morsel it runs in the dispatch, including one it steals and one from a later slot. The
 * same thread in another dispatch reads that dispatch's map, so it can carry a different id. A
 * nested inline dispatch does not consult the map.
 *
 * A pool worker drops its [[HashAggregate]] sum holder and its [[HashCount]] tables when its task
 * for the dispatch returns. A [[LongHashReduce]] table of at most 65536 slots stays on that thread
 * for the next reduce with the same operator. A larger one is dropped. The thread now outlives the
 * call, and those holders are keyed by the thread. Within the task the holder stays, including
 * across a nested inline dispatch and a morsel the worker steals. The inline path does not drop
 * it: the outer morsel may still read it after the nested call returns.
 *
 * Each `pool.execute` adds one to a counter on the calling thread. An inline dispatch does not
 * execute a task, so it does not add. The add is one plain store per submitted task, on the
 * caller, and the morsel body does not read it.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals"))
private[scarlet] final class MorselScheduler(
    size: Int,
    daemon: Boolean = true,
    namePrefix: String = "scarlet-morsel-",
) extends MorselExecutor:

  require(size > 0, s"thread pool size must be positive, got $size")

  private val nextWorkerId = new AtomicInteger(0)

  private val factory: ForkJoinPool.ForkJoinWorkerThreadFactory =
    (target: ForkJoinPool) =>
      Option(ForkJoinPool.defaultForkJoinWorkerThreadFactory.newThread(target)) match
        case Some(created) =>
          val workerId = nextWorkerId.getAndIncrement()
          created.setDaemon(daemon)
          created.setName(s"$namePrefix$workerId")
          created
        case None =>
          throw new IllegalStateException("fork join pool did not create a worker")

  private val uncaught: Thread.UncaughtExceptionHandler =
    (thread: Thread, thrown: Throwable) =>
      Option(thread.getThreadGroup).foreach(_.uncaughtException(thread, thrown))

  private val pool: ForkJoinPool = new ForkJoinPool(size, factory, uncaught, true)

  private final class LiveDispatch(
      val failure: AtomicReference[Throwable],
      val stopped: AtomicBoolean,
      val done: CountDownLatch,
      val slots: Int,
  )

  private val live = ConcurrentHashMap.newKeySet[LiveDispatch]()

  def map[M, A](morsels: Vector[M], parallelism: Int)(
      worker: (Int, M) => A,
  ): Vector[A] =
    dispatch(morsels, parallelism, byThread = false, (_, index, morsel) => worker(index, morsel))

  /** [[map]] without the visit it notes for each morsel. */
  override def mapSteps[M, A](steps: Vector[M], parallelism: Int)(
      worker: (Int, M) => A,
  ): Vector[A] =
    dispatch(
      steps,
      parallelism,
      byThread = false,
      (_, index, step) => worker(index, step),
      visits = false,
    )

  /**
   * Same schedule as [[map]]. The worker receives the thread id instead of the morsel index.
   *
   * Ids run from 0 until `min(parallelism, morsels.length)`. One thread keeps one id for every
   * morsel it runs, including a morsel it steals. `parallelism` of 1, or a single morsel, uses id
   * 0 on the calling thread. A nested dispatch on a pool worker also uses id 0, on that same
   * worker. The call joins before it returns, so a buffer written by id can be read afterwards
   * with plain stores.
   */
  def mapByThread[M, A](morsels: Vector[M], parallelism: Int)(
      worker: (Int, M) => A,
  ): Vector[A] =
    dispatch(morsels, parallelism, byThread = true, (id, _, morsel) => worker(id, morsel))

  def shutdown(): Unit = shutdown(30, TimeUnit.SECONDS)

  /**
   * Stops the pool and waits up to `timeout`. After that, live dispatches are failed with
   * [[com.ewoodbury.scarlet.core.internal.MorselPoolClosed]] and their latches are counted down so
   * a blocked [[map]] returns instead of hanging. A call from a worker of this pool shuts the pool
   * down and returns without waiting for itself.
   */
  private[scarlet] def shutdown(timeout: Long, unit: TimeUnit): Unit =
    if MorselScheduler.onInstance.get() eq this then pool.shutdown()
    else
      pool.shutdown()
      val finished =
        try pool.awaitTermination(timeout, unit)
        catch
          case _: InterruptedException =>
            Thread.currentThread.interrupt()
            false
      if !finished then
        // Fail live dispatches before interrupting their workers. Otherwise a worker's
        // InterruptedException can reach a caller first and replace MorselPoolClosed.
        abortLive()
        val _ = pool.shutdownNow()

  private def dispatch[M, A](
      morsels: Vector[M],
      parallelism: Int,
      byThread: Boolean,
      worker: (Int, Int, M) => A,
      visits: Boolean = true,
  ): Vector[A] =
    require(parallelism > 0, s"parallelism must be positive, got $parallelism")
    CancellationToken.checkCurrent()
    if (morsels.isEmpty) then Vector.empty
    else if (parallelism <= 1 || morsels.length == 1 || (MorselScheduler.onInstance.get() eq this))
    then onCaller(morsels, byThread, worker, visits)
    else
      val width = math.min(parallelism, morsels.length)
      run(width, morsels, worker, visits)

  private def onCaller[M, A](
      morsels: Vector[M],
      byThread: Boolean,
      worker: (Int, Int, M) => A,
      visits: Boolean,
  ): Vector[A] =
    morsels.iterator.zipWithIndex.map { (morsel, index) =>
      CancellationToken.checkCurrent()
      if visits then ColumnMetrics.visit()
      val id = if (byThread) then 0 else index
      worker(id, index, morsel)
    }.toVector

  @scala.annotation.nowarn(
    "id=E235",
  ) // Worker threads must capture Error/Throwable to propagate to caller.
  @SuppressWarnings(Array("org.wartremover.warts.Null", "org.wartremover.warts.Equals"))
  private def run[M, A](
      width: Int,
      morsels: Vector[M],
      worker: (Int, Int, M) => A,
      visits: Boolean,
  ): Vector[A] =
    val deques = Array.fill(width)(new ConcurrentLinkedDeque[Int])
    morsels.indices.foreach(index => deques(index % width).addLast(index))
    val slots = Array.fill(morsels.length)(new AtomicReference[Option[A]](None))
    val failure = new AtomicReference[Throwable]()
    val stopped = new AtomicBoolean(false)
    val ids = new ConcurrentHashMap[Thread, Integer]
    val done = new CountDownLatch(width)
    val captured = WorkerLocals.snapshot()
    val dispatch = new LiveDispatch(failure, stopped, done, width)
    val _ = live.add(dispatch)
    try
      (0 until width).foreach { slot =>
        val task: Runnable = () =>
          WorkerLocals.using(captured) {
            MorselScheduler.bindWorker(this) {
              try
                val id = claim(ids, slot)
                try drain(slot, id, deques, slots, stopped, failure, morsels, worker, visits)
                catch
                  case thrown: Throwable =>
                    record(stopped, failure, thrown)
                finally
                  HashAggregate.releaseSumWorkers()
                  LongHashReduce.releaseOversized()
                  HashCount.releaseWorkers()
                  LongHashCount.releaseWorkers()
              finally done.countDown()
            }
          }
        MorselScheduler.noteSubmit()
        try pool.execute(task)
        catch
          case rejected: RejectedExecutionException =>
            record(stopped, failure, rejected)
            done.countDown()
      }
      await(done)
    finally
      val _ = live.remove(dispatch)
    val thrown = failure.get()
    if thrown != null then throw thrown
    else if stopped.get() then throw new IllegalStateException("morsel worker failed")
    else
      slots.iterator.map { slotRef =>
        slotRef.get() match
          case Some(value) => value
          case None => throw new IllegalStateException("morsel finished without a result")
      }.toVector

  /**
   * Marks the dispatch stopped, then stores `thrown` if it is the first failure. The store does
   * not allocate. [[MorselScheduler.noteRecorded]] runs after the store, so a failure there cannot
   * drop the throwable the caller rethrows.
   */
  @scala.annotation.nowarn("id=E235")
  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def record(
      stopped: AtomicBoolean,
      failure: AtomicReference[Throwable],
      thrown: Throwable,
  ): Unit =
    stopped.set(true)
    val _ = failure.compareAndSet(null, thrown)
    try MorselScheduler.noteRecorded(thrown)
    catch case _: Throwable => ()

  private def abortLive(): Unit =
    val closed = new MorselPoolClosed
    live.forEach { dispatch =>
      dispatch.stopped.set(true)
      dispatch.failure.set(closed)
      (0 until dispatch.slots).foreach(_ => dispatch.done.countDown())
    }

  /** First slot this thread takes in the dispatch. A later slot on the same thread keeps it. */
  private def claim(ids: ConcurrentHashMap[Thread, Integer], slot: Int): Int =
    Option(ids.putIfAbsent(Thread.currentThread, Integer.valueOf(slot))) match
      case Some(existing) => existing.intValue
      case None => slot

  private def await(done: CountDownLatch): Unit =
    try done.await()
    catch
      case _: InterruptedException =>
        await(done)
        Thread.currentThread.interrupt()

  @tailrec
  @scala.annotation.nowarn(
    "id=E235",
  ) // Worker threads must capture Error/Throwable to propagate to caller.
  @SuppressWarnings(Array("org.wartremover.warts.Null", "org.wartremover.warts.Equals"))
  private def drain[M, A](
      slot: Int,
      id: Int,
      deques: Array[ConcurrentLinkedDeque[Int]],
      slots: Array[AtomicReference[Option[A]]],
      stopped: AtomicBoolean,
      failure: AtomicReference[Throwable],
      morsels: Vector[M],
      worker: (Int, Int, M) => A,
      visits: Boolean,
  ): Unit =
    if (!stopped.get() && failure.get() == null) then
      CancellationToken.checkCurrent()
      take(slot, deques, stopped) match
        case None => ()
        case Some(index) =>
          val morsel = morsels.lift(index).getOrElse {
            throw new IllegalArgumentException(s"missing morsel $index")
          }
          try
            if visits then ColumnMetrics.visit()
            slots(index).set(Some(worker(id, index, morsel)))
          catch case thrown: Throwable => record(stopped, failure, thrown)
          drain(slot, id, deques, slots, stopped, failure, morsels, worker, visits)

  private def take(
      slot: Int,
      deques: Array[ConcurrentLinkedDeque[Int]],
      stopped: AtomicBoolean,
  ): Option[Int] =
    if (stopped.get()) then None
    else Option(deques(slot).pollFirst()).orElse(steal(slot, deques))

  private def steal(slot: Int, deques: Array[ConcurrentLinkedDeque[Int]]): Option[Int] =
    deques.indices.iterator
      .filter(_ != slot)
      .map(other => Option(deques(other).pollLast()))
      .collectFirst { case Some(index) => index }

private[scarlet] object MorselScheduler:

  MorselExecutors.register(size => new MorselScheduler(size))
  BatchFold.bind()

  /** Forces factory registration so the compatibility executor is not the Inline fallback. */
  private[scarlet] def bindFactory(): Unit =
    MorselExecutors.register(size => new MorselScheduler(size))

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private[columnar] val onInstance: ThreadLocal[MorselScheduler] = new ThreadLocal

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private val active: ThreadLocal[MorselExecutor] = new ThreadLocal

  /**
   * Marks this thread as a worker of `scheduler` and binds object [[map]] / [[mapByThread]] to
   * that instance so a nested dispatch on the same pool runs inline.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Null", "org.wartremover.warts.Equals"))
  private[columnar] def bindWorker[A](scheduler: MorselScheduler)(body: => A): A =
    val previousInstance = onInstance.get()
    val previousActive = active.get()
    onInstance.set(scheduler)
    active.set(scheduler)
    try body
    finally
      if previousInstance == null then onInstance.remove() else onInstance.set(previousInstance)
      if previousActive == null then active.remove() else active.set(previousActive)

  /**
   * Runs `body` with `executor` as the target of [[map]] / [[mapByThread]]. Nested calls restore
   * the previous executor. Used by [[com.ewoodbury.scarlet.execution.PhysicalPlanner]] so kernel
   * call sites that still name this object use the query's pool.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Null", "org.wartremover.warts.Equals"))
  private[scarlet] def using[A](executor: MorselExecutor)(body: => A): A =
    val previous = active.get()
    active.set(executor)
    try body
    finally if previous == null then active.remove() else active.set(previous)

  @SuppressWarnings(Array("org.wartremover.warts.Null", "org.wartremover.warts.Equals"))
  private def current: MorselExecutor =
    val scoped = active.get()
    if scoped != null then scoped else MorselExecutors.compatibility

  def map[M, A](morsels: Vector[M], parallelism: Int)(
      worker: (Int, M) => A,
  ): Vector[A] =
    current.map(morsels, parallelism)(worker)

  def mapSteps[M, A](steps: Vector[M], parallelism: Int)(
      worker: (Int, M) => A,
  ): Vector[A] =
    current.mapSteps(steps, parallelism)(worker)

  def mapByThread[M, A](morsels: Vector[M], parallelism: Int)(
      worker: (Int, M) => A,
  ): Vector[A] =
    current.mapByThread(morsels, parallelism)(worker)

  /**
   * Submits observed by this thread. Workers do not touch it: `pool.execute` runs on the caller.
   * One cell, so a note does not allocate.
   */
  private val submitNotes = new ThreadLocal[Array[Long]]:
    override def initialValue(): Array[Long] = new Array[Long](1)

  /** Tasks this thread has passed to [[ForkJoinPool.execute]] since the thread started. */
  private[scarlet] def submittedOnCaller: Long = submitNotes.get()(0)

  private[columnar] def noteSubmit(): Unit =
    val slot = submitNotes.get()
    slot(0) = slot(0) + 1L

  /**
   * Test seam for assignment 1444. Invoked after a worker failure has been stored and the dispatch
   * has been marked stopped. The default is empty. A test may throw from here to simulate the
   * recording allocation failing; the stored failure still reaches the caller.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private[columnar] val recordHook: AtomicReference[Throwable => Unit] =
    new AtomicReference[Throwable => Unit]()

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private[columnar] def noteRecorded(thrown: Throwable): Unit =
    val hook = recordHook.get()
    if hook != null then hook(thrown)
