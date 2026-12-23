package com.ewoodbury.scarlet.api

import java.lang.invoke.{MethodHandle, MethodHandles, MethodType}
import java.util.concurrent.ExecutorService
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}

import com.ewoodbury.scarlet.core.*

/**
 * An isolated, closeable engine: one immutable [[com.ewoodbury.scarlet.core.EngineConfig]] plus
 * its own runtime components (row scheduler, shuffle, partitioner, broadcast, morsel pool), so two
 * engines with different settings run concurrently in one JVM without racing on the process
 * globals.
 *
 * Build collections with the [[Dataset]] companion. The actions run a collection under this
 * engine's conf and runtime on the calling thread, without writing the process `EngineConfig`, the
 * process `ScarletRuntime`, or the `ExecutionService` registry; the action's pool workers inherit
 * both through the worker snapshot. A collection built with [[Dataset]] also runs through the
 * static facade at any time — the facade keeps its process-wide behavior.
 *
 * [[close]] stops admitting actions and is idempotent. A pool the host supplied at construction
 * keeps running. An action already inside [[scoped]] finishes on the pools; [[close]] does not
 * wait for it, including when the call comes from that action or from one of its workers, so the
 * call cannot deadlock. Owned pools shut down when the last in-flight action leaves. An action
 * that has not entered, and every later action, fails with [[java.lang.IllegalStateException]] and
 * the message `this ScarletEngine is closed; an action cannot run after close`.
 */
final class ScarletEngine private (
    private val conf: EngineConfig,
    private val runtime: ScarletEngineAccess.EngineRuntime,
) extends AutoCloseable:

  private val closed = new AtomicBoolean(false)
  private val poolsClosed = new AtomicBoolean(false)
  private val inflight = new AtomicInteger(0)
  private val gate = new Object

  /** True once [[close]] has run; actions after that fail. */
  def isClosed: Boolean = closed.get()

  // --- actions bound to this engine ---

  /** Like [[Dataset.collect]], under this engine's conf and runtime. */
  def collect[A](collection: Dataset[A]): Iterable[A] =
    scoped(collection.collect())

  /** Like [[Dataset.collect]] with per-query `options`, under this engine. */
  def collect[A](collection: Dataset[A], options: QueryOptions): Iterable[A] =
    scoped(collection.collect(options))

  /** Like [[Dataset.collectColumns]], under this engine's conf and runtime. */
  def collectColumns[A](
      collection: Dataset[A],
  )(using ev: A =:= Row): Vector[ColumnarBatch] =
    scoped(collection.collectColumns())

  /** Like [[Dataset.collectColumns]] with per-query `options`, under this engine. */
  def collectColumns[A](
      collection: Dataset[A],
      options: QueryOptions,
  )(using ev: A =:= Row): Vector[ColumnarBatch] =
    scoped(collection.collectColumns(options))

  /** Like [[Dataset.openColumns]], under this engine's conf and runtime. */
  def openColumns[A](collection: Dataset[A])(using ev: A =:= Row): ColumnarCursor =
    scoped(collection.openColumns())

  /** Like [[Dataset.openColumns]] with per-query `options`, under this engine. */
  def openColumns[A](
      collection: Dataset[A],
      options: QueryOptions,
  )(using ev: A =:= Row): ColumnarCursor =
    scoped(collection.openColumns(options))

  /** Like [[Dataset.count]], under this engine's conf and runtime. */
  def count[A](collection: Dataset[A]): Long =
    scoped(collection.count())

  /** Like [[Dataset.count]] with per-query `options`, under this engine. */
  def count[A](collection: Dataset[A], options: QueryOptions): Long =
    scoped(collection.count(options))

  /** Like [[Dataset.explain]], planned under this engine's conf. */
  def explain[A](collection: Dataset[A]): String =
    scoped(collection.explain())

  /** Like [[Dataset.collectMeasured]], under this engine's conf and runtime. */
  def collectMeasured[A](collection: Dataset[A]): Measured[Iterable[A]] =
    scoped(collection.collectMeasured())

  /** Like [[Dataset.countMeasured]], under this engine's conf and runtime. */
  def countMeasured[A](collection: Dataset[A]): Measured[Long] =
    scoped(collection.countMeasured())

  /**
   * Runs `body` on the calling thread under this engine's conf and runtime. The SQL entry points
   * use it too: `Sql.run(engine, statement, tables)` is exactly that call around the SQL body.
   */
  def scoped[A](body: => A): A =
    if !enter() then refuseClosed()
    try EngineConfig.withOverride(conf)(runtime.scoped(body))
    finally leave()

  /**
   * Stops admitting actions. An action already inside [[scoped]] finishes; this does not wait for
   * it, so a call from that action or from one of its workers returns and does not deadlock. Owned
   * pools shut down when the last in-flight action leaves. A pool the host supplied at
   * construction keeps running. Idempotent: a second call does nothing.
   */
  override def close(): Unit =
    val shutdown = gate.synchronized {
      if !closed.compareAndSet(false, true) then false
      else inflight.get() == 0
    }
    if shutdown then shutdownOwned()

  private def enter(): Boolean = gate.synchronized {
    if closed.get() then false
    else
      val _ = inflight.incrementAndGet()
      true
  }

  private def leave(): Unit =
    val shutdown = gate.synchronized {
      val left = inflight.decrementAndGet()
      closed.get() && left == 0
    }
    if shutdown then shutdownOwned()

  private def shutdownOwned(): Unit =
    if poolsClosed.compareAndSet(false, true) then runtime.close()

  private def refuseClosed(): Nothing =
    throw new IllegalStateException(
      "this ScarletEngine is closed; an action cannot run after close",
    )

/** Internal engine construction and runtime registration for the scarlet modules. */
private[scarlet] object ScarletEngineAccess:

  /**
   * The runtime an engine owns: built by the execution module's factory, closed with the engine.
   */
  trait EngineRuntime extends AutoCloseable:
    /** Runs `body` with this runtime as the calling thread's Scarlet runtime. */
    def scoped[A](body: => A): A

  /** Builds an engine runtime from a conf; `executor` is a host pool the engine borrows. */
  type RuntimeFactory = (EngineConfig, Option[ExecutorService]) => EngineRuntime

  private val ctor: MethodHandle =
    MethodHandles
      .privateLookupIn(classOf[ScarletEngine], MethodHandles.lookup())
      .findConstructor(
        classOf[ScarletEngine],
        MethodType.methodType(
          java.lang.Void.TYPE,
          classOf[EngineConfig],
          classOf[EngineRuntime],
        ),
      )

  private val confGetter: MethodHandle =
    MethodHandles
      .privateLookupIn(classOf[ScarletEngine], MethodHandles.lookup())
      .findGetter(classOf[ScarletEngine], "conf", classOf[EngineConfig])

  // Installed once by the execution module's initialization; absent when that module is not on
  // the classpath, which engine creation reports.
  private val runtimeFactory = new AtomicReference[Option[RuntimeFactory]](None)

  def conf(engine: ScarletEngine): EngineConfig =
    confGetter.invoke(engine) match
      case found: EngineConfig => found
      case _ => throw new IllegalStateException("ScarletEngine is missing its configuration")

  private def build(conf: EngineConfig, runtime: EngineRuntime): ScarletEngine =
    ctor.invoke(conf, runtime) match
      case found: ScarletEngine => found
      case _ => throw new IllegalStateException("ScarletEngine constructor returned another type")

  /** Creates an engine over `conf`; it owns its row scheduler and morsel pool. */
  def apply(conf: EngineConfig): ScarletEngine =
    create(conf, None)

  /**
   * Creates an engine over `conf` that borrows `executor`: the engine runs its row tasks on the
   * pool and leaves it running when the engine closes.
   */
  def apply(conf: EngineConfig, executor: ExecutorService): ScarletEngine =
    create(conf, Some(executor))

  private def create(conf: EngineConfig, executor: Option[ExecutorService]): ScarletEngine =
    DatasetService.ensureModuleLoaded()
    runtimeFactory.get() match
      case Some(factory) => build(conf, factory(conf, executor))
      case None =>
        throw new IllegalStateException(
          "cannot create a ScarletEngine: the execution module is not on the classpath " +
            "(scarlet-execution installs the engine runtime)",
        )

  /** Installs the engine runtime factory; the execution module calls it once at initialization. */
  def registerEngineRuntime(factory: RuntimeFactory): Unit =
    runtimeFactory.set(Some(factory))
