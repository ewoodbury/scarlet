package com.ewoodbury.scarlet.execution

import java.util.concurrent.atomic.AtomicLong

import com.ewoodbury.scarlet.columnar.{ColumnMetrics, CountingSink, MetricsSink, SpillStore}
import com.ewoodbury.scarlet.core.{JobScope, MorselExecutor, RetryPolicy, ScarletConf}
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.runtime.api.{
  BroadcastService,
  Partitioner,
  ShuffleService,
  TaskScheduler,
}

/**
 * Live view of the spill fields on a [[com.ewoodbury.scarlet.core.ScarletConf]]. Spill routing is
 * unchanged; leftover files from stores opened under this context are released with the job.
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

  def from(conf: ScarletConf): SpillSettings =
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
 * [[QueryContext.compatibility]] reads process-global [[com.ewoodbury.scarlet.core.ScarletConf]]
 * live, so DistCollection, Sql.run, and the public [[DefaultExecutionService]] methods keep their
 * signatures and the same mid-action `ScarletConf.set` behavior. The runtime components
 * (scheduler, shuffle, partitioner, broadcast) are resolved once when the context is created, so a
 * later `ScarletRuntime.set` or thread-local override is not visible to that action.
 * [[QueryContext.of]] holds the conf and runtime it was given.
 *
 * The runtime reached through this context owns both the row [[scheduler]] pool and the
 * [[morsels]] pool. They stay two pools: a row task may wait on morsel work, and one shared fixed
 * pool can deadlock. [[mapMorsels]] dispatches on [[morsels]], not a hidden process-wide pool.
 * During `lower` / `try*`, kernel sites that still call
 * [[com.ewoodbury.scarlet.columnar.MorselScheduler]] object methods are bound to the same
 * executor. Public [[DefaultExecutionService]] methods run under [[QueryContext.run]], which binds
 * [[com.ewoodbury.scarlet.core.JobScope]] to [[jobId]] and then releases that job's shuffle,
 * broadcast, and leftover spill, including when the action fails with an [[Exception]] or an
 * [[Error]]. Writes on row or morsel workers inherit the same job id through
 * [[com.ewoodbury.scarlet.core.WorkerLocals]]. An untagged write (no active job) still lives until
 * an explicit `clear()`. Row-scheduler submissions made through this context use [[retryPolicy]],
 * which retries only transient failures. Permanent failures (cancellation, a closed morsel pool, a
 * columnar decline or closed-kernel refusal, and a user [[ClassCastException]]) are never retried.
 *
 * Memory budget fields live on [[com.ewoodbury.scarlet.core.ScarletConf]]
 * (`broadcastBuildBudgetBytes`, `spillBudgetBytes`). [[memory]] is the one query-scoped account
 * for group, sort, and live column-batch working sets. Spill stays off unless
 * [[com.ewoodbury.scarlet.core.ScarletConf.spillEnabled]] is set.
 */
private[scarlet] final class QueryContext private (
    confOf: () => ScarletConf,
    runtime: ScarletRuntime.RuntimeComponents,
    val jobId: JobId,
    dedicated: Option[MetricsSink],
):

  def conf: ScarletConf = confOf()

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
   * reserve here. The account is cleared when the job is released.
   */
  val memory: MemoryAccount = MemoryAccount(
    () => conf.spillBudgetBytes,
    () => conf.spillEnabled,
  )

  /**
   * Metrics for this query. An explicit [[QueryContext.of]] context holds its own
   * [[com.ewoodbury.scarlet.columnar.CountingSink]], isolated from every other job. A
   * [[QueryContext.compatibility]] context reads the process-wide installed sink live: a later
   * [[com.ewoodbury.scarlet.columnar.ColumnMetrics.install]] is visible, and two concurrent
   * compatibility jobs that do not bind a dedicated sink still share that slot.
   */
  def metrics: MetricsSink = dedicated.getOrElse(ColumnMetrics.sink)

  /** Dedicated sink for an explicit context, if this query has one. */
  private[execution] def dedicatedMetrics: Option[MetricsSink] = dedicated

  /** Policy from the current [[conf]]. Used for row-scheduler submissions from this context. */
  def retryPolicy: RetryPolicy = conf.retryPolicy

  /**
   * Dispatches on this context's [[morsels]] pool, not the row [[scheduler]]. Kernel call sites
   * that still name [[com.ewoodbury.scarlet.columnar.MorselScheduler]] are routed here during
   * `lower` / `try*`.
   */
  def mapMorsels[M, A](morsels: Vector[M], parallelism: Int)(worker: (Int, M) => A): Vector[A] =
    runtime.morsels.map(morsels, parallelism)(worker)

  /**
   * Drops shuffle, broadcast, and leftover spill tagged with [[jobId]]. Each backplane is released
   * independently: a failure in one does not skip the others. The first error is rethrown and
   * later errors are added as suppressed. Safe to call more than once. Does not shut down the
   * runtime pools.
   */
  def release(): Unit =
    QueryContext.firstFailure(
      () => shuffle.releaseJob(jobId.toLong),
      () => broadcast.releaseJob(jobId.toLong),
      () => SpillStore.releaseJob(jobId.toLong),
    ) match
      case Some(failure) =>
        memory.reset()
        throw failure
      case None =>
        memory.reset()

private[scarlet] object QueryContext:

  private val jobs = new AtomicLong(0L)

  private val liveConf: () => ScarletConf = () => ScarletConf.get

  /**
   * A new job id. Conf is read live from the process global. Runtime components are the
   * [[com.ewoodbury.scarlet.runtime.ScarletRuntime]] in effect at this call, held for the life of
   * the context.
   */
  def compatibility: QueryContext =
    of(liveConf, ScarletRuntime.get, JobId(jobs.incrementAndGet()), None)

  /** An explicit context that holds `conf` and `runtime`. Allocates a job id. */
  def of(conf: ScarletConf, runtime: ScarletRuntime.RuntimeComponents): QueryContext =
    of(() => conf, runtime, JobId(jobs.incrementAndGet()), Some(new CountingSink))

  /**
   * An explicit context with a chosen job id. Test and internal helpers only; public callers
   * should use [[of]] and let the job id be allocated.
   */
  private[execution] def of(
      conf: ScarletConf,
      runtime: ScarletRuntime.RuntimeComponents,
      jobId: JobId,
  ): QueryContext =
    of(() => conf, runtime, jobId, Some(new CountingSink))

  private def of(
      confOf: () => ScarletConf,
      runtime: ScarletRuntime.RuntimeComponents,
      jobId: JobId,
      dedicated: Option[MetricsSink],
  ): QueryContext =
    new QueryContext(confOf, runtime, jobId, dedicated)

  /**
   * A context whose scheduler, shuffle, and partitioner are the instances given here. Broadcast is
   * taken from the current [[com.ewoodbury.scarlet.runtime.ScarletRuntime]]. Conf stays live. Used
   * by the three-argument [[DAGScheduler]], [[JoinExecutor]], and [[ShuffleHandler]] helpers so
   * those components and the context cannot disagree.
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
    )

  /**
   * Binds [[com.ewoodbury.scarlet.core.JobScope]] to `query.jobId` for `body`, then
   * [[QueryContext.release]]s that job. Release runs on success, on failure (including a thrown
   * [[Error]]), and when the body is cancelled. A release error is added as a suppressed throwable
   * when `body` already failed, and is rethrown only when `body` succeeded.
   */
  @scala.annotation.nowarn(
    "id=E235",
  ) // Contract: release runs and suppresses errors even on Error.
  def run[A](query: QueryContext)(body: QueryContext => A): A =
    JobScope.using(query.jobId.toLong) {
      withMetrics(query) {
        val outcome: Either[Throwable, A] =
          try Right[Throwable, A](body(query))
          catch case failed: Throwable => Left[Throwable, A](failed)
        try query.release()
        catch
          case released: Throwable =>
            outcome match
              case Left(failed) =>
                failed.addSuppressed(released)
              case Right(_) =>
                throw released
        outcome match
          case Right(value) => value
          case Left(failed) => throw failed
      }
    }

  /**
   * Binds this query's dedicated metrics sink, if it has one, for `body`. Workers inherit the job
   * id through [[com.ewoodbury.scarlet.core.JobScope]], so notes on morsel or row threads go to
   * the same sink. A compatibility context has no dedicated sink and leaves the process-wide slot
   * in place.
   */
  private[execution] def withMetrics[A](query: QueryContext)(body: => A): A =
    query.dedicatedMetrics match
      case Some(sink) =>
        JobScope.using(query.jobId.toLong) {
          ColumnMetrics.withJobSink(query.jobId.toLong, sink)(body)
        }
      case None => body

  /** Runs each action; later exceptions are suppressed on the first failure. */
  private def firstFailure(actions: (() => Unit)*): Option[Exception] =
    actions.foldLeft(Option.empty[Exception]) { (seen, action) =>
      try
        action()
        seen
      catch
        case thrown: Exception =>
          seen match
            case Some(first) =>
              first.addSuppressed(thrown)
              seen
            case None => Some(thrown)
    }
