package com.ewoodbury.scarlet.execution

import java.util.concurrent.atomic.AtomicLong

import com.ewoodbury.scarlet.columnar.{ColumnMetrics, MetricsSink, MorselScheduler}
import com.ewoodbury.scarlet.core.{RetryPolicy, ScarletConf}
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.runtime.api.{
  BroadcastService,
  Partitioner,
  ShuffleService,
  TaskScheduler,
}

/**
 * Live view of the spill fields on a [[ScarletConf]]. Spill routing is unchanged in this PR; later
 * P1.4 work can key cleanup off the owning [[QueryContext]].
 */
final case class SpillSettings(
    enabled: Boolean,
    budgetBytes: Long,
    directory: String,
    maxFiles: Int,
    maxBytes: Long,
    fanIn: Int,
)

object SpillSettings:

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
 * Per-query execution wiring: conf, task scheduler, shuffle, partitioner, broadcast, spill,
 * metrics, and a job id.
 *
 * [[QueryContext.compatibility]] reads the process-global [[ScarletConf]] and [[ScarletRuntime]]
 * live, so DistCollection, Sql.run, and the public [[DefaultExecutionService]] methods keep their
 * signatures and the same mid-action `ScarletConf.set` or thread-local runtime behavior.
 * [[QueryContext.of]] holds the conf and runtime it was given.
 *
 * This type is plumbing. It does not unify the two pools, does not scope shuffle, broadcast, or
 * spill cleanup to the job, and does not classify retries. Seams for later PRs:
 *
 *   - P1.3: [[mapMorsels]] and [[mapMorselsByThread]] still dispatch on the process-wide
 *     [[MorselScheduler]] ForkJoinPool. Row tasks still use [[scheduler]]. The two pools stay
 *     separate.
 *   - P1.4: [[jobId]] is allocated per context and is not used for cleanup. Shuffle, broadcast,
 *     and spill data still live until an explicit `clear()`.
 *   - P1.5: [[retryPolicy]] is the policy built from [[conf]] and is not consulted here.
 *     [[RetryPolicy]] still retries every exception when `retryableExceptions` is empty.
 *
 * Layout helpers such as `ColumnarPlannerNodes.batchSize` and most kernel join-budget sites still
 * read `ScarletConf.get` in this PR. A later PR should take those from this context. Memory budget
 * fields already live on [[ScarletConf]] (`broadcastBuildBudgetBytes`, `spillBudgetBytes`); there
 * is no separate budget object.
 */
final class QueryContext private (
    confOf: () => ScarletConf,
    runtimeOf: () => ScarletRuntime.RuntimeComponents,
    val jobId: Long,
):

  def conf: ScarletConf = confOf()

  private def runtime: ScarletRuntime.RuntimeComponents = runtimeOf()

  def scheduler: TaskScheduler = runtime.scheduler

  def shuffle: ShuffleService = runtime.shuffle

  def partitioner: Partitioner = runtime.partitioner

  def broadcast: BroadcastService = runtime.broadcast

  /** Spill fields from the current [[conf]]. */
  def spill: SpillSettings = SpillSettings.from(conf)

  /**
   * The process-wide installed metrics sink. This context does not install or restore one; a later
   * [[ColumnMetrics.install]] is visible to an existing compatibility context.
   */
  def metrics: MetricsSink = ColumnMetrics.sink

  /** Policy from the current [[conf]]. Not used to classify retries in this PR. */
  def retryPolicy: RetryPolicy = conf.retryPolicy

  /**
   * P1.3 seam: still the process-wide morsel pool, not [[scheduler]]. This PR does not rewrite
   * kernel call sites to go through this helper.
   */
  def mapMorsels[M, A](morsels: Vector[M], parallelism: Int)(worker: (Int, M) => A): Vector[A] =
    MorselScheduler.map(morsels, parallelism)(worker)

  /** Same dispatch as [[mapMorsels]], with the thread id passed to the worker. */
  def mapMorselsByThread[M, A](morsels: Vector[M], parallelism: Int)(
      worker: (Int, M) => A,
  ): Vector[A] =
    MorselScheduler.mapByThread(morsels, parallelism)(worker)

object QueryContext:

  private val jobs = new AtomicLong(0L)

  private val liveConf: () => ScarletConf = () => ScarletConf.get

  private val liveRuntime: () => ScarletRuntime.RuntimeComponents = () => ScarletRuntime.get

  /**
   * A new job id, reading process-global conf and runtime live rather than snapshotting them.
   */
  def compatibility: QueryContext =
    new QueryContext(liveConf, liveRuntime, jobs.incrementAndGet())

  /** An explicit context that holds `conf` and `runtime`. Allocates a job id. */
  def of(conf: ScarletConf, runtime: ScarletRuntime.RuntimeComponents): QueryContext =
    of(conf, runtime, jobs.incrementAndGet())

  /** An explicit context with a chosen job id. */
  def of(
      conf: ScarletConf,
      runtime: ScarletRuntime.RuntimeComponents,
      jobId: Long,
  ): QueryContext =
    new QueryContext(() => conf, () => runtime, jobId)
