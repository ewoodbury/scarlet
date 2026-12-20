package com.ewoodbury.scarlet.api

import java.util.concurrent.ExecutorService
import java.util.concurrent.atomic.{AtomicBoolean, AtomicReference}

import com.ewoodbury.scarlet.core.*

/**
 * An isolated, closeable engine: one immutable [[com.ewoodbury.scarlet.core.ScarletConf]] plus its
 * own runtime components (row scheduler, shuffle, partitioner, broadcast, morsel pool), so two
 * engines with different settings run concurrently in one JVM without racing on the process
 * globals.
 *
 * The factories build the same collections the [[DistCollection]] companion builds — creating a
 * collection runs nothing. The actions run a collection under this engine's conf and runtime on
 * the calling thread, without writing the process `ScarletConf`, the process `ScarletRuntime`, or
 * the `ExecutionService` registry; the action's pool workers inherit both through the worker
 * snapshot. A collection created here also runs through the static facade at any time — the facade
 * keeps its process-wide behavior.
 *
 * [[close]] shuts the engine's owned pools down and is idempotent; a pool the host supplied at
 * construction keeps running. An action after `close` fails with
 * [[java.lang.IllegalStateException]].
 */
final class ScarletEngine private[api] (
    /** The engine's immutable configuration. */
    val conf: ScarletConf,
    private val runtime: ScarletEngine.EngineRuntime,
) extends AutoCloseable:

  private val closed = new AtomicBoolean(false)

  /** True once [[close]] has run; actions after that fail. */
  def isClosed: Boolean = closed.get()

  // --- factories, equivalent to the DistCollection companion ---

  /** Like [[DistCollection.apply]]: splits `data` into exactly `numPartitions` partitions. */
  def apply[A](data: Iterable[A], numPartitions: Int): DistCollection[A] =
    DistCollection(data, numPartitions)

  /** Like [[DistCollection.ofInts]]. */
  def ofInts(values: Array[Int], numPartitions: Int): DistCollection[Int] =
    DistCollection.ofInts(values, numPartitions)

  /** Like [[DistCollection.ofLongs]]. */
  def ofLongs(values: Array[Long], numPartitions: Int): DistCollection[Long] =
    DistCollection.ofLongs(values, numPartitions)

  /** Like [[DistCollection.ofBools]]. */
  def ofBools(values: Array[Boolean], numPartitions: Int): DistCollection[Boolean] =
    DistCollection.ofBools(values, numPartitions)

  /** Like [[DistCollection.ofStrings]]. */
  def ofStrings(values: Array[String], numPartitions: Int): DistCollection[String] =
    DistCollection.ofStrings(values, numPartitions)

  /** Like [[DistCollection.ofDoubles]]. */
  def ofDoubles(values: Array[Double], numPartitions: Int): DistCollection[Double] =
    DistCollection.ofDoubles(values, numPartitions)

  /** Like [[DistCollection.ofFloats]]. */
  def ofFloats(values: Array[Float], numPartitions: Int): DistCollection[Float] =
    DistCollection.ofFloats(values, numPartitions)

  /** Like [[DistCollection.ofIntPairs]]. */
  def ofIntPairs(
      keys: Array[Int],
      values: Array[Int],
      numPartitions: Int,
  ): DistCollection[(Int, Int)] =
    DistCollection.ofIntPairs(keys, values, numPartitions)

  /** Like [[DistCollection.ofColumns]]. */
  def ofColumns(
      inputs: Vector[WideInput],
      numPartitions: Int,
  ): DistCollection[WideRow] =
    DistCollection.ofColumns(inputs, numPartitions)

  /** Like [[DistCollection.ofLongPairs]]. */
  def ofLongPairs(
      keys: Array[Long],
      values: Array[Long],
      numPartitions: Int,
  ): DistCollection[(Long, Long)] =
    DistCollection.ofLongPairs(keys, values, numPartitions)

  // --- actions bound to this engine ---

  /** Like [[DistCollection.collect]], under this engine's conf and runtime. */
  def collect[A](collection: DistCollection[A]): Iterable[A] =
    scoped(collection.collect())

  /** Like [[DistCollection.collect]] with per-query `options`, under this engine. */
  def collect[A](collection: DistCollection[A], options: QueryOptions): Iterable[A] =
    scoped(collection.collect(options))

  /** Like [[DistCollection.collectColumns]], under this engine's conf and runtime. */
  def collectColumns[A](
      collection: DistCollection[A],
  )(using ev: A =:= WideRow): Vector[ColumnarBatch] =
    scoped(collection.collectColumns())

  /** Like [[DistCollection.openColumns]], under this engine's conf and runtime. */
  def openColumns[A](collection: DistCollection[A])(using ev: A =:= WideRow): ColumnarCursor =
    scoped(collection.openColumns())

  /** Like [[DistCollection.openColumns]] with per-query `options`, under this engine. */
  def openColumns[A](
      collection: DistCollection[A],
      options: QueryOptions,
  )(using ev: A =:= WideRow): ColumnarCursor =
    scoped(collection.openColumns(options))

  /** Like [[DistCollection.count]], under this engine's conf and runtime. */
  def count[A](collection: DistCollection[A]): Long =
    scoped(collection.count())

  /** Like [[DistCollection.count]] with per-query `options`, under this engine. */
  def count[A](collection: DistCollection[A], options: QueryOptions): Long =
    scoped(collection.count(options))

  /** Like [[DistCollection.explain]], planned under this engine's conf. */
  def explain[A](collection: DistCollection[A]): String =
    scoped(collection.explain())

  /** Like [[DistCollection.collectMeasured]], under this engine's conf and runtime. */
  def collectMeasured[A](collection: DistCollection[A]): Measured[Iterable[A]] =
    scoped(collection.collectMeasured())

  /** Like [[DistCollection.countMeasured]], under this engine's conf and runtime. */
  def countMeasured[A](collection: DistCollection[A]): Measured[Long] =
    scoped(collection.countMeasured())

  /**
   * Runs `body` on the calling thread under this engine's conf and runtime. The SQL entry points
   * use it too: `Sql.run(engine, statement, tables)` is exactly that call around the SQL body.
   */
  def scoped[A](body: => A): A =
    requireOpen()
    ScarletConf.withOverride(conf)(runtime.scoped(body))

  /**
   * Shuts the engine's owned pools down. A pool the host supplied at construction keeps running.
   * Idempotent: a second call does nothing.
   */
  override def close(): Unit =
    if closed.compareAndSet(false, true) then runtime.close()

  private def requireOpen(): Unit =
    if closed.get() then
      throw new IllegalStateException(
        "this ScarletEngine is closed; an action cannot run after close",
      )

object ScarletEngine:

  /**
   * The runtime an engine owns: built by the factory the execution module installs, set as the
   * calling thread's runtime for the duration of an action, and closed with the engine. Opaque to
   * scarlet-api, which cannot see scarlet-runtime.
   */
  trait EngineRuntime extends AutoCloseable:
    /** Runs `body` with this runtime as the calling thread's Scarlet runtime. */
    def scoped[A](body: => A): A

  /** Builds an engine runtime from a conf; `executor` is a host pool the engine borrows. */
  private[scarlet] type RuntimeFactory = (ScarletConf, Option[ExecutorService]) => EngineRuntime

  // Installed once by the execution module's initialization; absent when that module is not on
  // the classpath, which engine creation reports.
  private val runtimeFactory = new AtomicReference[Option[RuntimeFactory]](None)

  /** Creates an engine over `conf`; it owns its row scheduler and morsel pool. */
  def apply(conf: ScarletConf): ScarletEngine =
    create(conf, None)

  /**
   * Creates an engine over `conf` that borrows `executor`: the engine runs its row tasks on the
   * pool and leaves it running when the engine closes.
   */
  def apply(conf: ScarletConf, executor: ExecutorService): ScarletEngine =
    create(conf, Some(executor))

  private def create(conf: ScarletConf, executor: Option[ExecutorService]): ScarletEngine =
    DistCollectionService.ensureModuleLoaded()
    runtimeFactory.get() match
      case Some(factory) => new ScarletEngine(conf, factory(conf, executor))
      case None =>
        throw new IllegalStateException(
          "cannot create a ScarletEngine: the execution module is not on the classpath " +
            "(scarlet-execution installs the engine runtime)",
        )

  /** Installs the engine runtime factory; the execution module calls it once at initialization. */
  private[scarlet] def registerEngineRuntime(factory: RuntimeFactory): Unit =
    runtimeFactory.set(Some(factory))

end ScarletEngine
