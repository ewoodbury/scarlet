package com.ewoodbury.scarlet.runtime

import com.ewoodbury.scarlet.core.{MorselExecutor, MorselExecutors, ScarletConf, WorkerLocals}
import com.ewoodbury.scarlet.runtime.api.*
import com.ewoodbury.scarlet.runtime.local.*

/**
 * Global wiring holder for the active Scarlet runtime (scheduler, shuffle, morsel executor, etc.).
 *
 * The runtime owns both the row [[TaskScheduler]] pool and the [[MorselExecutor]] pool. They stay
 * two pools: a row task may wait on morsel work, and putting that wait on the same fixed pool can
 * deadlock when every row worker is blocked. [[RuntimeComponents.close]] shuts both down when this
 * component owns a distinct morsel executor. The process-wide compatibility morsel executor is
 * left running so later public actions can still dispatch.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Var",
    "org.wartremover.warts.Null",
    "org.wartremover.warts.Equals",
  ),
)
object ScarletRuntime:
  @volatile private var current: RuntimeComponents =
    RuntimeComponents(
      scheduler = new LocalTaskScheduler(ScarletConf.get.threadPoolSize),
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
      finally
        if previous == null then threadLocal.remove()
        else threadLocal.set(previous)
    },
  )

  final case class RuntimeComponents(
      scheduler: TaskScheduler,
      shuffle: ShuffleService,
      partitioner: Partitioner,
      broadcast: BroadcastService,
      morsels: MorselExecutor = MorselExecutors.compatibility,
  ) extends AutoCloseable:

    /**
     * Shuts down the row scheduler. The morsel executor is closed only when it is not the
     * process-wide compatibility instance, so a bench that swaps only the row scheduler does not
     * kill morsel dispatch for later work.
     */
    def close(): Unit =
      scheduler.shutdown()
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
