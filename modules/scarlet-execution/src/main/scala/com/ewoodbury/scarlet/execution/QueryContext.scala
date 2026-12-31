package com.ewoodbury.scarlet.execution

import java.util.concurrent.atomic.{AtomicInteger, AtomicLong, AtomicReference}

import com.ewoodbury.scarlet.columnar.internal.{
  ColumnMetrics,
  CountingSink,
  MetricsSink,
  SpillStore,
}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.runtime.api.{
  BroadcastService,
  Partitioner,
  ShuffleService,
  TaskScheduler,
}

/**
 * Live view of the spill fields on a [[com.ewoodbury.scarlet.core.internal.EngineConfig]]. Spill
 * routing is unchanged; leftover files from stores opened under this context are released with the
 * job.
 */
private[scarlet] final case class SpillSettings(
    enabled: Boolean,
    budgetBytes: Long,
    directory: String,
    maxFiles: Int,
    maxBytes: Long,
    fanIn: Int,
)

private[scarlet] object SpillSettings:

  def from(conf: EngineConfig): SpillSettings =
    SpillSettings(
      enabled = conf.spillEnabled,
      budgetBytes = conf.spillBudgetBytes,
      directory = conf.spillDirectory,
      maxFiles = conf.spillMaxFiles,
      maxBytes = conf.spillMaxBytes,
      fanIn = conf.spillFanIn,
    )

/**
 * Identifier allocated for one [[QueryContext]]. Used to release that job's shuffle, broadcast,
 * and spill.
 */
private[scarlet] opaque type JobId = Long

private[scarlet] object JobId:
  private[execution] def apply(value: Long): JobId = value

  extension (self: JobId) def toLong: Long = self

/**
 * Per-query execution wiring: conf, task scheduler, shuffle, partitioner, broadcast, spill,
 * metrics, and a job id.
 *
 * [[QueryContext.compatibility]] reads process-global
 * [[com.ewoodbury.scarlet.core.internal.EngineConfig]] live, so Dataset, Sql.run, and the public
 * [[DefaultExecutionService]] methods keep their signatures and the same mid-action
 * `EngineConfig.set` behavior. The runtime components (scheduler, shuffle, partitioner, broadcast)
 * are resolved once when the context is created, so a later `ScarletRuntime.set` or thread-local
 * override is not visible to that action. [[QueryContext.of]] holds the conf and runtime it was
 * given.
 *
 * The runtime reached through this context owns both the row [[scheduler]] pool and the
 * [[morsels]] pool. They stay two pools: a row task may wait on morsel work, and one shared fixed
 * pool can deadlock. [[mapMorsels]] dispatches on [[morsels]], not a hidden process-wide pool.
 * During `lower` / `try*`, kernel sites that still call
 * [[com.ewoodbury.scarlet.columnar.internal.MorselScheduler]] object methods are bound to the same
 * executor. Public [[DefaultExecutionService]] methods run under [[QueryContext.run]], which binds
 * [[com.ewoodbury.scarlet.core.internal.JobScope]] to [[jobId]] and then releases that job's
 * shuffle, broadcast, and leftover spill, including when the action fails with an [[Exception]] or
 * an [[Error]]. Writes on row or morsel workers inherit the same job id through
 * [[com.ewoodbury.scarlet.core.internal.WorkerLocals]]. An untagged write (no active job) still
 * lives until an explicit `clear()`. Row-scheduler submissions made through this context use
 * [[retryPolicy]], which retries only transient failures. Permanent failures (cancellation, a
 * closed morsel pool, a columnar decline or closed-kernel refusal, and a user
 * [[ClassCastException]]) are never retried.
 *
 * Memory budget fields live on [[com.ewoodbury.scarlet.core.internal.EngineConfig]]
 * (`broadcastBuildBudgetBytes`, `spillBudgetBytes`). [[memory]] is the one query-scoped account
 * for group, sort, and live column-batch working sets. Spill stays off unless
 * [[com.ewoodbury.scarlet.core.internal.EngineConfig.spillEnabled]] is set.
 *
 * A context also carries per-query `QueryOptions`: a memory limit on [[memory]], input and result
 * row limits, per-query spill caps that spill stores opened under the options use, a timeout, and
 * a cancellation token. `compatibility` reads the options bound on the creating thread; `of` with
 * options takes them explicitly. Options never mutate the process conf. `run` checks the token
 * before the body and once more after it, so a cancelled or timed-out query produces no result,
 * and every path releases the job.
 */
private[scarlet] final class QueryContext private (
    confOf: () => EngineConfig,
    runtime: ScarletRuntime.RuntimeComponents,
    val jobId: JobId,
    dedicated: Option[MetricsSink],
    val options: QueryOptions,
):

  def conf: EngineConfig = confOf()

  /**
   * The token this query checks at its checkpoints: the one `QueryOptions` carries, or one this
   * context owns when the options set a timeout without a token. None when the query has neither.
   */
  val token: Option[CancellationToken] =
    options.cancellation.orElse {
      if options.timeout.isDefined then Some(new CancellationToken) else None
    }

  /**
   * Options effective inside [[QueryContext.run]]: attaches [[token]] when `options` set a timeout
   * without an explicit token so task and morsel checkpoints see the watchdog fire.
   */
  private[execution] val effectiveOptions: QueryOptions =
    token match
      case Some(active) if options.cancellation.isEmpty =>
        options.copy(cancellation = Some(active))
      case _ => options

  def scheduler: TaskScheduler = runtime.scheduler

  def shuffle: ShuffleService = runtime.shuffle

  def partitioner: Partitioner = runtime.partitioner

  def broadcast: BroadcastService = runtime.broadcast

  /** Morsel pool owned by [[runtime]]. Compatibility contexts share the process default. */
  def morsels: MorselExecutor = runtime.morsels

  /** Spill fields from the current [[conf]]. */
  def spill: SpillSettings = SpillSettings.from(conf)

  /**
   * One memory account for this query. Group and sort spill decisions, and live staged batches,
   * reserve here. The account is cleared when the job is released. When the query options set a
   * memory limit, a reservation over it fails the query with
   * [[com.ewoodbury.scarlet.core.MemoryLimitExceededException]].
   */
  val memory: MemoryAccount = MemoryAccount(
    () => conf.spillBudgetBytes,
    () => conf.spillEnabled,
    () => options.memoryLimitBytes,
  )

  /**
   * Test seam (package-private): when set, the next [[release]] throws this instance after
   * releasing the stores, so a test can make cleanup fail with the very throwable the body threw.
   * Cleared when consumed, so a repeated [[release]] behaves normally.
   */
  private[execution] val releaseFailure = new AtomicReference[Option[Throwable]](None)

  /**
   * Metrics for this query. An explicit [[QueryContext.of]] context holds its own
   * [[com.ewoodbury.scarlet.columnar.internal.CountingSink]], isolated from every other job. A
   * [[QueryContext.compatibility]] context reads the process-wide installed sink live: a later
   * [[com.ewoodbury.scarlet.columnar.internal.ColumnMetrics.install]] is visible, and two
   * concurrent compatibility jobs that do not bind a dedicated sink still share that slot.
   */
  def metrics: MetricsSink = dedicated.getOrElse(ColumnMetrics.sink)

  /** Dedicated sink for an explicit context, if this query has one. */
  private[execution] def dedicatedMetrics: Option[MetricsSink] = dedicated

  /** This query's id as a decimal string — the id the public metrics listeners report. */
  val queryId: String = jobId.toLong.toString

  private val fallbacks = new AtomicInteger(0)

  /**
   * Columnar kernels this query's run refused at run time and fell back to rows. A plan the
   * planner routed to rows from the start is not counted here; the metrics report the planner's
   * choice separately.
   */
  def fallbackCount: Int = fallbacks.get()

  /** Records one runtime fallback to the row path and tells the public listeners. */
  private[execution] def noteFallback(reason: String): Unit =
    val _ = fallbacks.incrementAndGet()
    ScarletJfr.fallback(queryId, reason)
    QueryMetricsListeners.notifyFallback(queryId, reason)

  /** Policy from the current [[conf]]. Used for row-scheduler submissions from this context. */
  def retryPolicy: RetryPolicy = conf.retryPolicy

  /**
   * Dispatches on this context's [[morsels]] pool, not the row [[scheduler]]. Kernel call sites
   * that still name [[com.ewoodbury.scarlet.columnar.internal.MorselScheduler]] are routed here
   * during `lower` / `try*`.
   */
  def mapMorsels[M, A](morsels: Vector[M], parallelism: Int)(worker: (Int, M) => A): Vector[A] =
    runtime.morsels.map(morsels, parallelism)(worker)

  /**
   * Drops shuffle, broadcast, and leftover spill tagged with [[jobId]]. Each backplane is released
   * independently: a failure in one does not skip the others. The first error is rethrown and
   * later errors are added as suppressed. Safe to call more than once. Does not shut down the
   * runtime pools.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.Null"))
  @scala.annotation.nowarn("id=E235") // Contract: memory.reset() must run even on Error/OOM.
  def release(): Unit =
    val id = jobId.toLong
    val injected = releaseFailure.getAndSet(None)
    var first: Throwable = null
    try
      injected.foreach { thrown => first = thrown }
      try shuffle.releaseJob(id)
      catch case thrown: Throwable => if first eq null then first = thrown
      try broadcast.releaseJob(id)
      catch
        case thrown: Throwable =>
          if first eq null then first = thrown
          else if thrown ne first then first.addSuppressed(thrown)
      try SpillStore.releaseJob(id)
      catch
        case thrown: Throwable =>
          if first eq null then first = thrown
          else if thrown ne first then first.addSuppressed(thrown)
    finally memory.reset()
    if first ne null then throw first

  /**
   * Starts the timeout watchdog for this context's options when they set a timeout; the returned
   * handle cancels the pending fire. A nested context inherits the outer timeout and schedules its
   * own fire on the same token: the first fire wins, and each [[QueryContext.run]] cancels its own
   * handle in `finally`.
   */
  private[execution] def startWatchdog(): Option[() => Unit] =
    options.timeout match
      case Some(after) =>
        token match
          case Some(fireToken) => Some(QueryWatchdog.schedule(fireToken, after))
          case None => None
      case None => None

  /**
   * Fires the timeout of a query that began at `began` when it has elapsed. The watchdog's thread
   * may wake late on a busy machine, and a query past its deadline must not give a result.
   */
  private def fireElapsed(began: Long): Unit =
    for
      after <- options.timeout
      fireToken <- token
      if System.nanoTime() - began >= after.toNanos
    do
      val _ = fireToken.fireTimeout(after)

private[scarlet] object QueryContext:

  private val jobs = new AtomicLong(0L)

  private val liveConf: () => EngineConfig = () => EngineConfig.get

  /**
   * A new job id. Conf is read live from the process global. Runtime components are the
   * [[com.ewoodbury.scarlet.runtime.ScarletRuntime]] in effect at this call, held for the life of
   * the context. Per-query options are the ones bound on the submitting thread by
   * `QueryOptions.using`, which the public options-aware entry points set; unbound, they are
   * `QueryOptions.default` and the query behaves as it always has.
   */
  def compatibility: QueryContext =
    of(liveConf, ScarletRuntime.get, JobId(jobs.incrementAndGet()), None, QueryOptions.current)

  /** An explicit context that holds `conf` and `runtime`. Allocates a job id. */
  def of(conf: EngineConfig, runtime: ScarletRuntime.RuntimeComponents): QueryContext =
    of(
      () => conf,
      runtime,
      JobId(jobs.incrementAndGet()),
      Some(new CountingSink),
      QueryOptions.default,
    )

  /**
   * An explicit context that holds `conf`, `runtime`, and per-query `options`. Allocates a job id
   * and its own [[com.ewoodbury.scarlet.columnar.internal.CountingSink]]. Options set here never
   * mutate the process `EngineConfig` for other queries.
   */
  def of(
      conf: EngineConfig,
      runtime: ScarletRuntime.RuntimeComponents,
      options: QueryOptions,
  ): QueryContext =
    of(() => conf, runtime, JobId(jobs.incrementAndGet()), Some(new CountingSink), options)

  /**
   * An explicit context with a chosen job id. Test and internal helpers only; public callers
   * should use [[of]] and let the job id be allocated.
   */
  private[execution] def of(
      conf: EngineConfig,
      runtime: ScarletRuntime.RuntimeComponents,
      jobId: JobId,
  ): QueryContext =
    of(() => conf, runtime, jobId, Some(new CountingSink), QueryOptions.default)

  private def of(
      confOf: () => EngineConfig,
      runtime: ScarletRuntime.RuntimeComponents,
      jobId: JobId,
      dedicated: Option[MetricsSink],
      options: QueryOptions,
  ): QueryContext =
    new QueryContext(confOf, runtime, jobId, dedicated, options)

  /**
   * A context whose scheduler, shuffle, and partitioner are the instances given here. Broadcast is
   * taken from the current [[com.ewoodbury.scarlet.runtime.ScarletRuntime]]. Conf stays live. Used
   * by the three-argument [[DAGScheduler]], [[JoinExecutor]], and [[ShuffleHandler]] helpers so
   * those components and the context cannot disagree. Per-query options are the ones bound on the
   * creating thread, so a nested context inherits the query it belongs to.
   */
  private[execution] def fromComponents(
      shuffle: ShuffleService,
      scheduler: TaskScheduler,
      partitioner: Partitioner,
  ): QueryContext =
    of(
      liveConf,
      ScarletRuntime.RuntimeComponents(
        scheduler = scheduler,
        shuffle = shuffle,
        partitioner = partitioner,
        broadcast = ScarletRuntime.get.broadcast,
        morsels = ScarletRuntime.get.morsels,
      ),
      JobId(jobs.incrementAndGet()),
      None,
      QueryOptions.current,
    )

  /**
   * Binds [[com.ewoodbury.scarlet.core.internal.JobScope]] to `query.jobId` for `body`, then
   * [[QueryContext.release]]s that job. Release runs on success, on failure (including a thrown
   * [[Error]]), and when the body is cancelled. A release error is added as a suppressed throwable
   * when `body` already failed, and is rethrown only when `body` succeeded.
   *
   * The query's cancellation token is checked before `body` starts and once more after it returns:
   * a cancelled or timed-out query never produces a result, and cleanup runs on every path. When
   * the options set a timeout, the watchdog is scheduled for this run and cancelled in `finally`.
   */
  @scala.annotation.nowarn(
    "id=E235",
  ) // Contract: release runs and suppresses errors even on Error.
  def run[A](query: QueryContext)(body: QueryContext => A): A =
    val nested = MemoryScope.current.isDefined
    val recordEnd = ScarletJfr.queryEndEnabled
    val started = if recordEnd then System.nanoTime() else 0L
    if ScarletJfr.queryStartEnabled then ScarletJfr.queryStart(query.queryId, query.jobId.toLong)
    val result =
      try
        val began = System.nanoTime()
        val watchdog = query.startWatchdog()
        try
          withOptions(query) {
            JobScope.using(query.jobId.toLong) {
              withMetrics(query) {
                checkToken(query)
                val value =
                  try
                    query.memory.attach(MemoryPool.shared, nested, () => checkToken(query))
                    body(query)
                  catch
                    case failed: Throwable =>
                      try query.release()
                      catch
                        case released: Throwable =>
                          if released ne failed then failed.addSuppressed(released)
                      throw failed
                query.release()
                query.fireElapsed(began)
                checkToken(query)
                value
              }
            }
          }
        finally
          watchdog match
            case Some(cancel) => cancel()
            case None => ()
      catch
        case failed: Throwable =>
          if recordEnd then
            ScarletJfr.queryEnd(
              query.queryId,
              query.jobId.toLong,
              "failure",
              System.nanoTime() - started,
              query.fallbackCount,
            )
          throw failed
    if recordEnd then
      ScarletJfr.queryEnd(
        query.queryId,
        query.jobId.toLong,
        "success",
        System.nanoTime() - started,
        query.fallbackCount,
      )
    result

  /**
   * Binds the query's memory account, and its effective options unless the thread already holds
   * that same instance.
   */
  private def withOptions[A](query: QueryContext)(body: => A): A =
    val effective = query.effectiveOptions
    MemoryScope.using(Some(query.memory)) {
      if QueryOptions.current eq effective then body
      else QueryOptions.using(effective)(body)
    }

  private def checkToken(query: QueryContext): Unit =
    query.token match
      case Some(active) => active.throwIfCancelled()
      case None => ()

  /**
   * Binds this query's dedicated metrics sink, if it has one, for `body`. Workers inherit the job
   * id through [[com.ewoodbury.scarlet.core.internal.JobScope]], so notes on morsel or row threads
   * go to the same sink. A compatibility context has no dedicated sink and leaves the process-wide
   * slot in place.
   */
  private[execution] def withMetrics[A](query: QueryContext)(body: => A): A =
    query.dedicatedMetrics match
      case Some(sink) =>
        JobScope.using(query.jobId.toLong) {
          ColumnMetrics.withJobSink(query.jobId.toLong, sink)(body)
        }
      case None => body

  /** Runs each action; later exceptions are suppressed on the first failure. */
  private[execution] def firstFailure(actions: (() => Unit)*): Option[Exception] =
    actions.foldLeft(Option.empty[Exception]) { (seen, action) =>
      try
        action()
        seen
      catch
        case thrown: Exception =>
          seen match
            case Some(first) =>
              if thrown ne first then first.addSuppressed(thrown)
              seen
            case None => Some(thrown)
    }
