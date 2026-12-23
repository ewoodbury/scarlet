package com.ewoodbury.scarlet.runtime

import com.ewoodbury.scarlet.core.internal.{EngineConfig, WorkerLocals}
import com.ewoodbury.scarlet.core.{MorselExecutor, MorselExecutors}
import com.ewoodbury.scarlet.runtime.api.*
import com.ewoodbury.scarlet.runtime.local.*

/**
 * Global wiring holder for the active Scarlet runtime (scheduler, shuffle, morsel executor, etc.).
 *
 * The runtime owns both the row [[com.ewoodbury.scarlet.runtime.api.TaskScheduler]] pool and the
 * [[com.ewoodbury.scarlet.core.MorselExecutor]] pool. They stay two pools: a row task may wait on
 * morsel work, and putting that wait on the same fixed pool can deadlock when every row worker is
 * blocked. [[RuntimeComponents.close]] shuts down only pools this component owns. The process-wide
 * default row scheduler and compatibility morsel executor are left running, including when a
 * [[RuntimeComponents.copy]] still shares them.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Var",
    "org.wartremover.warts.Null",
    "org.wartremover.warts.Equals",
  ),
)
private[scarlet] object ScarletRuntime:
  private val processScheduler: TaskScheduler =
    new LocalTaskScheduler(EngineConfig.get.threadPoolSize)

  @volatile private var current: RuntimeComponents =
    RuntimeComponents(
      scheduler = processScheduler,
      shuffle = new LocalShuffleService,
      partitioner = new HashPartitioner,
      broadcast = new LocalBroadcastService,
    )

  // Optional per-thread override to isolate tests or specific executions
  private val threadLocal: ThreadLocal[RuntimeComponents | Null] =
    new ThreadLocal[RuntimeComponents | Null]()

  WorkerLocals.register(
    () => Option(threadLocal.get()),
    (captured, body) => {
      val previous = threadLocal.get()
      captured match
        case Some(components: RuntimeComponents) => threadLocal.set(components)
        case _ => threadLocal.remove()
      try body()
      finally restore(previous)
    },
  )

  private def restore(previous: RuntimeComponents | Null): Unit =
    if previous == null then threadLocal.remove()
    else threadLocal.set(previous)

  final case class RuntimeComponents(
      scheduler: TaskScheduler,
      shuffle: ShuffleService,
      partitioner: Partitioner,
      broadcast: BroadcastService,
      morsels: MorselExecutor = MorselExecutors.compatibility,
  ) extends AutoCloseable:

    /**
     * Shuts down pools this component owns. The process-default row scheduler and the
     * compatibility morsel executor are left running, so `copy` of [[ScarletRuntime.get]] cannot
     * take them down.
     */
    def close(): Unit =
      if !(scheduler eq processScheduler) then scheduler.shutdown()
      if !(morsels eq MorselExecutors.compatibility) then morsels.close()

    def shutdown(): Unit = close()

  def get: RuntimeComponents = {
    Option(threadLocal.get()).getOrElse(current)
  }

  /** Sets the global runtime components (visible to all threads that don't override). */
  def set(components: RuntimeComponents): Unit = current = components

  /** Sets runtime components only for the current thread. */
  def setForCurrentThread(components: RuntimeComponents): Unit =
    threadLocal.set(components)

  /** Clears the thread-local override (restores global components). */
  def clearThreadLocal(): Unit = threadLocal.remove()

  /**
   * Runs `body` with `components` as this thread's runtime override, restoring any override the
   * thread had before. A Scarlet engine action uses it so the engine's components serve the call
   * on the submitting thread — and, through the worker snapshot, its pool workers — without
   * touching the process global.
   */
  private[scarlet] def withForCurrentThread[A](components: RuntimeComponents)(body: => A): A =
    val previous = threadLocal.get()
    threadLocal.set(components)
    try body
    finally restore(previous)
