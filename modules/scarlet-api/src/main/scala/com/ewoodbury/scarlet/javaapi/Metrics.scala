package com.ewoodbury.scarlet.javaapi

import com.ewoodbury.scarlet.core.{
  ExecutionMetrics as CoreMetrics,
  QueryMetricsListener,
  QueryMetricsListeners,
}

/**
 * What one measured action ran and published. `outputRows` is null when the action returned a
 * scalar. `inputRows` is `-1` when the run did not count input rows. `wallNanos` is the action
 * itself, not context setup.
 */
final class ExecutionMetrics private[javaapi] (metrics: CoreMetrics):

  /** Nanoseconds the action itself took. */
  def wallNanos(): Long = metrics.wallTime.toNanos

  /** Result rows, or null when the action returned a scalar. */
  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  def outputRows(): java.lang.Long = metrics.outputRows match
    case Some(rows) => java.lang.Long.valueOf(rows)
    case None => null

  /** Peak accounted working-set bytes. Not a heap measurement. */
  def peakAccountedBytes(): Long = metrics.peakAccountedBytes

  /** Spill files the query published. Zero when it did not spill. */
  def spillFileCount(): Long = metrics.spillFileCount

  /** Spill bytes the query published. Zero when it did not spill. */
  def spillByteCount(): Long = metrics.spillByteCount

  /** Column batches the query published. Zero on a row-only run. */
  def publishedBatches(): Long = metrics.publishedBatches

  /** True when the planner chose the columnar path. */
  def columnarPath(): Boolean = metrics.columnarPath

  /** The id the listener events report for this run. Empty when there is no query context. */
  def queryId(): String = metrics.queryId

  /** Rows in the plan's sources when the run started, or `-1` when they were not counted. */
  def inputRows(): Long = metrics.inputRows

  /** Columnar kernels that refused at run time and fell back to rows. */
  def fallbackCount(): Int = metrics.fallbackCount

/**
 * One measured result and the metrics of the run that produced it.
 */
final class Measured[T] private[javaapi] (value: T, measured: ExecutionMetrics):

  /** The value the plain action would have returned. */
  def result(): T = value

  /** The metrics of that run. */
  def metrics(): ExecutionMetrics = measured

/**
 * What a host observes about the queries this process runs. Override only the events it cares
 * about. Events arrive on the thread of the action that produced them. An implementation must be
 * thread-safe and must not block. An exception from a listener never fails the query.
 *
 * Register with [[MetricsListeners]]. With no listener registered, nothing changes.
 */
abstract class MetricsListener:

  /** One public action started, under the id the other events report. */
  def onQueryStart(queryId: String): Unit = ()

  /** One measured action finished, before the result is returned. */
  def onQueryEnd(queryId: String, metrics: ExecutionMetrics): Unit = ()

  /** One action published spill. `bytes` is everything that action's spill store published. */
  def onSpill(queryId: String, bytes: Long): Unit = ()

  /**
   * One columnar kernel refused the plan at run time and the query fell back to rows. `reason`
   * names the refused plan node.
   */
  def onFallback(queryId: String, reason: String): Unit = ()

/** The process-wide Java metrics listeners. Registration is thread-safe. */
object MetricsListeners:

  private val adapters =
    new java.util.concurrent.ConcurrentHashMap[MetricsListener, QueryMetricsListener]

  /** Registers `listener`. Registering the same instance twice registers it once. */
  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  def register(listener: MetricsListener): Unit =
    if listener == null then
      throw new IllegalArgumentException("a metrics listener must not be null")
    val adapter = adapters.computeIfAbsent(listener, listener => new Adapter(listener))
    QueryMetricsListeners.register(adapter)

  /** Removes `listener`. Removing one that is not registered does nothing. */
  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  def unregister(listener: MetricsListener): Unit =
    val adapter = adapters.remove(listener)
    if adapter != null then QueryMetricsListeners.unregister(adapter)

  private final class Adapter(listener: MetricsListener) extends QueryMetricsListener:
    override def onQueryStart(queryId: String): Unit = listener.onQueryStart(queryId)
    override def onQueryEnd(queryId: String, metrics: CoreMetrics): Unit =
      listener.onQueryEnd(queryId, new ExecutionMetrics(metrics))
    override def onSpill(queryId: String, bytes: Long): Unit = listener.onSpill(queryId, bytes)
    override def onFallback(queryId: String, reason: String): Unit =
      listener.onFallback(queryId, reason)
