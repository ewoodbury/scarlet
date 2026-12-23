package com.ewoodbury.scarlet.core

import java.lang.invoke.{MethodHandle, MethodHandles, MethodType}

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
/** Internal per-query spill caps, hidden from the public bytecode of [[QueryOptions]]. */
private[scarlet] final class SpillCaps(val files: Option[Int], val bytes: Option[Long])

final class QueryOptions private (
    val memoryLimitBytes: Option[Long],
    private val spill: SpillCaps,
    val timeout: Option[FiniteDuration],
    val cancellation: Option[CancellationToken],
    val maxInputRows: Option[Long],
    val maxResultRows: Option[Long],
):
  require(
    memoryLimitBytes.forall(_ > 0L),
    s"memoryLimitBytes must be > 0, got $memoryLimitBytes",
  )
  require(maxInputRows.forall(_ > 0L), s"maxInputRows must be > 0, got $maxInputRows")
  require(maxResultRows.forall(_ > 0L), s"maxResultRows must be > 0, got $maxResultRows")
  require(spill.files.forall(_ > 0), s"spillMaxFiles must be > 0, got ${spill.files}")
  require(spill.bytes.forall(_ > 0L), s"spillMaxBytes must be > 0, got ${spill.bytes}")
  require(
    timeout.forall(_.toNanos > 0L),
    s"timeout must be a positive duration, got $timeout",
  )

  /** A copy with the given fields replaced; spill caps stay as they are. */
  def copy(
      memoryLimitBytes: Option[Long] = this.memoryLimitBytes,
      timeout: Option[FiniteDuration] = this.timeout,
      cancellation: Option[CancellationToken] = this.cancellation,
      maxInputRows: Option[Long] = this.maxInputRows,
      maxResultRows: Option[Long] = this.maxResultRows,
  ): QueryOptions =
    QueryOptionsAccess.build(
      memoryLimitBytes,
      spill,
      timeout,
      cancellation,
      maxInputRows,
      maxResultRows,
    )

  override def equals(other: Any): Boolean = other match
    case that: QueryOptions =>
      memoryLimitBytes == that.memoryLimitBytes && spill.files == that.spill.files &&
      spill.bytes == that.spill.bytes && timeout == that.timeout &&
      cancellation == that.cancellation && maxInputRows == that.maxInputRows &&
      maxResultRows == that.maxResultRows
    case _ => false

  override def hashCode(): Int =
    java.util.Objects.hash(
      memoryLimitBytes,
      spill.files,
      spill.bytes,
      timeout,
      cancellation,
      maxInputRows,
      maxResultRows,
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

  /** Options for one action with the user-facing bounds. */
  def apply(
      memoryLimitBytes: Option[Long] = None,
      timeout: Option[FiniteDuration] = None,
      cancellation: Option[CancellationToken] = None,
      maxInputRows: Option[Long] = None,
      maxResultRows: Option[Long] = None,
  ): QueryOptions =
    QueryOptionsAccess.build(
      memoryLimitBytes,
      SpillCaps(None, None),
      timeout,
      cancellation,
      maxInputRows,
      maxResultRows,
    )

/** Internal factories and spill-cap readers for [[QueryOptions]]. */
private[scarlet] object QueryOptionsAccess:

  private val ctor: MethodHandle =
    MethodHandles
      .privateLookupIn(classOf[QueryOptions], MethodHandles.lookup())
      .findConstructor(
        classOf[QueryOptions],
        MethodType.methodType(
          java.lang.Void.TYPE,
          classOf[Option[?]],
          classOf[SpillCaps],
          classOf[Option[?]],
          classOf[Option[?]],
          classOf[Option[?]],
          classOf[Option[?]],
        ),
      )

  private val spillGetter: MethodHandle =
    MethodHandles
      .privateLookupIn(classOf[QueryOptions], MethodHandles.lookup())
      .findGetter(classOf[QueryOptions], "spill", classOf[SpillCaps])

  def build(
      memoryLimitBytes: Option[Long],
      spill: SpillCaps,
      timeout: Option[FiniteDuration],
      cancellation: Option[CancellationToken],
      maxInputRows: Option[Long],
      maxResultRows: Option[Long],
  ): QueryOptions =
    ctor.invoke(
      memoryLimitBytes,
      spill,
      timeout,
      cancellation,
      maxInputRows,
      maxResultRows,
    ) match
      case found: QueryOptions => found
      case _ => throw new IllegalStateException("QueryOptions constructor returned another type")

  def withSpill(
      memoryLimitBytes: Option[Long] = None,
      spillMaxFiles: Option[Int] = None,
      spillMaxBytes: Option[Long] = None,
      timeout: Option[FiniteDuration] = None,
      cancellation: Option[CancellationToken] = None,
      maxInputRows: Option[Long] = None,
      maxResultRows: Option[Long] = None,
  ): QueryOptions =
    build(
      memoryLimitBytes,
      SpillCaps(spillMaxFiles, spillMaxBytes),
      timeout,
      cancellation,
      maxInputRows,
      maxResultRows,
    )

  private def spillOf(options: QueryOptions): SpillCaps =
    spillGetter.invoke(options) match
      case found: SpillCaps => found
      case _ => throw new IllegalStateException("QueryOptions is missing its spill caps")

  def spillMaxFiles(options: QueryOptions): Option[Int] = spillOf(options).files

  def spillMaxBytes(options: QueryOptions): Option[Long] = spillOf(options).bytes
