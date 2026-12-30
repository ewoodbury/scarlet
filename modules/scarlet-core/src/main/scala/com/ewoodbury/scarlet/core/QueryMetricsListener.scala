package com.ewoodbury.scarlet.core

import java.util.concurrent.CopyOnWriteArrayList

/**
 * What a host observes about the queries this process runs. Every method defaults to doing
 * nothing, so a listener overrides only the events it cares about.
 *
 * Events arrive on the thread of the action that produced them: `onQueryStart` and the spill and
 * fallback events fire for every public action that runs, and `onQueryEnd` fires for the measured
 * actions (`collectMeasured` and `countMeasured`), the actions that build a full
 * [[ExecutionMetrics]]. An unmeasured action reports its start, spill, and fallback events only.
 * An implementation must be thread-safe and must not block: the engine waits for it. An exception
 * thrown from a listener never fails the query — it is logged at WARNING and the query continues.
 *
 * Register on [[QueryMetricsListeners]]; with no listener registered nothing changes. The internal
 * metrics sink stays internal.
 */
trait QueryMetricsListener:

  /** One public action started, under the id the other events report. */
  def onQueryStart(queryId: String): Unit = ()

  /**
   * One measured action finished, with the metrics of the run, before the measured result is
   * returned to the caller.
   */
  def onQueryEnd(queryId: String, metrics: ExecutionMetrics): Unit = ()

  /**
   * One action published spill. `bytes` is everything that action's spill store published, in one
   * call per action that spilled.
   */
  def onSpill(queryId: String, bytes: Long): Unit = ()

  /**
   * One columnar kernel refused the plan at run time and the query fell back to rows; `reason`
   * names the refused plan node. A plan the planner routed to rows from the start does not fire
   * this — [[ExecutionMetrics.columnarPath]] reports that decision instead.
   */
  def onFallback(queryId: String, reason: String): Unit = ()

/**
 * The public metrics listeners of this process. Registration is thread-safe and may happen while
 * queries run; a listener sees events from registration until unregistration, including events
 * raised on other threads.
 */
object QueryMetricsListeners:

  private val listeners = new CopyOnWriteArrayList[QueryMetricsListener]

  private lazy val logger: System.Logger =
    System.getLogger("com.ewoodbury.scarlet.core.QueryMetricsListeners")

  /** Registers `listener`. Registering the same instance twice registers it once. */
  def register(listener: QueryMetricsListener): Unit =
    val _ = listeners.addIfAbsent(listener)

  /** Removes `listener`. Removing one that is not registered does nothing. */
  def unregister(listener: QueryMetricsListener): Unit =
    val _ = listeners.remove(listener)

  private[scarlet] def notifyStart(queryId: String): Unit =
    forEach(listener => listener.onQueryStart(queryId))

  private[scarlet] def notifyEnd(queryId: String, metrics: ExecutionMetrics): Unit =
    forEach(listener => listener.onQueryEnd(queryId, metrics))

  private[scarlet] def notifySpill(queryId: String, bytes: Long): Unit =
    forEach(listener => listener.onSpill(queryId, bytes))

  private[scarlet] def notifyFallback(queryId: String, reason: String): Unit =
    forEach(listener => listener.onFallback(queryId, reason))

  /**
   * Calls `body` on every registered listener. A listener exception is logged and reaches neither
   * the other listeners nor the query.
   */
  private def forEach(body: QueryMetricsListener => Unit): Unit =
    listeners.forEach { listener =>
      try body(listener)
      catch
        case failed: Exception =>
          logger.log(
            System.Logger.Level.WARNING,
            s"a QueryMetricsListener failed: ${failed.getClass.getName}: ${failed.getMessage}",
            failed,
          )
    }
