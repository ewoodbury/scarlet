package com.ewoodbury.scarlet.core

import scala.concurrent.duration.FiniteDuration

/**
 * Per-query bounds for one action: a memory limit on the working set the query accounts, input and
 * result row limits, spill caps, a timeout, and a cooperative cancellation token. Every field
 * defaults to today's behavior: no limit, the process-wide spill caps, no timeout, no
 * cancellation.
 *
 * Options are per query and never mutate [[EngineConfig]] for other queries. The public entry
 * points that take them bind them for the duration of the action with `using`; pool workers
 * inherit the bound options through [[WorkerLocals]], so nested work of the same query sees them
 * too. A host can wrap any action in `using` itself.
 *
 * `memoryLimitBytes` bounds the working set the execution engine's `MemoryAccount` accounts for
 * the query — the group, sort, and live column-batch working sets that reserve there. It is not a
 * hard heap cap: it does not count driver-side local collections, buffers the engine does not
 * reserve, or any other allocation. When a reservation would take the accounted working set over
 * the limit, the query fails with [[MemoryLimitExceededException]], which names the limit and the
 * observed bytes.
 *
 * `maxInputRows` bounds the leaf source rows of the action. Rows already in memory are counted
 * before the action runs, the same count metrics report as input rows for those sources. A table
 * scan counts the rows its cursor actually yields and fails as soon as the pulled rows pass the
 * limit. `maxResultRows` bounds the rows an action returns. A count or other scalar aggregate
 * returns one value, so `maxResultRows` does not bound it. Either limit, when set and exceeded,
 * fails the action with [[RowLimitExceededException]] before a success is reported. `None` keeps
 * today's unbounded behavior. The two row limits are the last fields so existing positional
 * callers keep the previous argument order.
 *
 * `spillMaxFiles` and `spillMaxBytes` are per-query replacements for the process-wide spill caps
 * of the same name, with the same exclusive-upper-bound semantics; a spill store opened while
 * these options are in effect uses them. `timeout` fires the query's cancellation token when it
 * elapses, and the query fails at its next checkpoint with
 * [[java.util.concurrent.TimeoutException]]. Cancellation is cooperative: checkpoints sit at query
 * start, task attempts, and morsel dispatches, so a single long user function cannot be preempted.
 */
final case class QueryOptions(
    /** Accounted working-set limit in bytes; None keeps today's unbounded behavior. */
    memoryLimitBytes: Option[Long] = None,
    /**
     * Per-query exclusive cap on files one spill store may publish; None uses the process conf.
     */
    private[scarlet] spillMaxFiles: Option[Int] = None,
    /**
     * Per-query exclusive cap on bytes one spill store may publish; None uses the process conf.
     */
    private[scarlet] spillMaxBytes: Option[Long] = None,
    /** Query timeout; None never times out. The timeout fires the query's cancellation token. */
    timeout: Option[FiniteDuration] = None,
    /**
     * Token another thread can cancel to stop this query at its next checkpoint; None, no token.
     */
    cancellation: Option[CancellationToken] = None,
    /**
     * Maximum leaf source rows the action may read. None keeps today's unbounded behavior. An
     * in-memory source counts its partitions. A table scan counts rows the cursor yields.
     */
    maxInputRows: Option[Long] = None,
    /**
     * Maximum rows the action may return. None keeps today's unbounded behavior. A scalar
     * aggregate is not bounded by this limit.
     */
    maxResultRows: Option[Long] = None,
):
  require(
    memoryLimitBytes.forall(_ > 0L),
    s"memoryLimitBytes must be > 0, got $memoryLimitBytes",
  )
  require(maxInputRows.forall(_ > 0L), s"maxInputRows must be > 0, got $maxInputRows")
  require(maxResultRows.forall(_ > 0L), s"maxResultRows must be > 0, got $maxResultRows")
  require(spillMaxFiles.forall(_ > 0), s"spillMaxFiles must be > 0, got $spillMaxFiles")
  require(spillMaxBytes.forall(_ > 0L), s"spillMaxBytes must be > 0, got $spillMaxBytes")
  require(
    timeout.forall(_.toNanos > 0L),
    s"timeout must be a positive duration, got $timeout",
  )

object QueryOptions:

  /** Options that keep today's behavior: no limits, no caps, no timeout, no cancellation. */
  val default: QueryOptions = QueryOptions()

  private val scoped = new ThreadLocal[QueryOptions]:
    override def initialValue(): QueryOptions = default

  /**
   * Binds `options` as this thread's query options for `body`, and restores the previous binding
   * when `body` returns, throws, or is cancelled. Nesting is safe: an inner binding wins for its
   * own body. Public entry points call this; a host can wrap any action in it.
   */
  def using[A](options: QueryOptions)(body: => A): A =
    val previous = scoped.get()
    scoped.set(options)
    try body
    finally scoped.set(previous)

  /** The options bound on this thread, or [[default]] when none are bound. */
  def current: QueryOptions = scoped.get()
