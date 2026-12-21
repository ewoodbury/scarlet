package com.ewoodbury.scarlet.api

import java.util.concurrent.ExecutorService
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}

import com.ewoodbury.scarlet.core.*

/**
 * An isolated, closeable engine: one immutable [[com.ewoodbury.scarlet.core.EngineConfig]] plus
 * its own runtime components (row scheduler, shuffle, partitioner, broadcast, morsel pool), so two
 * engines with different settings run concurrently in one JVM without racing on the process
 * globals.
 *
 * The factories build the same collections the [[Dataset]] companion builds — creating a
 * collection runs nothing. The actions run a collection under this engine's conf and runtime on
 * the calling thread, without writing the process `EngineConfig`, the process `ScarletRuntime`, or
 * the `ExecutionService` registry; the action's pool workers inherit both through the worker
 * snapshot. A collection created here also runs through the static facade at any time — the facade
 * keeps its process-wide behavior.
 *
 * [[close]] stops admitting actions and is idempotent. A pool the host supplied at construction
 * keeps running. An action already inside [[scoped]] finishes on the pools; [[close]] does not
 * wait for it, including when the call comes from that action or from one of its workers, so the
 * call cannot deadlock. Owned pools shut down when the last in-flight action leaves. An action
 * that has not entered, and every later action, fails with [[java.lang.IllegalStateException]] and
 * the message `this ScarletEngine is closed; an action cannot run after close`.
 */
final class ScarletEngine private[api] (
    /** The engine's immutable configuration. */
    val conf: EngineConfig,
    private val runtime: ScarletEngine.EngineRuntime,
) extends AutoCloseable:

  private val closed = new AtomicBoolean(false)
  private val poolsClosed = new AtomicBoolean(false)
  private val inflight = new AtomicInteger(0)
  private val gate = new Object

  /** True once [[close]] has run; actions after that fail. */
  def isClosed: Boolean = closed.get()

  // --- factories, equivalent to the Dataset companion ---

  /** Like [[Dataset.from]]: one partition, the same default the readers use. */
  def dataset[A](data: Iterable[A]): Dataset[A] =
    apply(data, 1)

  /** Like [[Dataset.apply]]: splits `data` into exactly `numPartitions` partitions. */
  def apply[A](data: Iterable[A], numPartitions: Int = 1): Dataset[A] =
    Dataset(data, numPartitions)

  /** Like [[Dataset.ofInts]] with one partition. */
  def ofInts(values: Array[Int]): Dataset[Int] =
    Dataset.ofInts(values)

  /** Like [[Dataset.ofInts]]. */
  def ofInts(values: Array[Int], numPartitions: Int): Dataset[Int] =
    Dataset.ofInts(values, numPartitions)

  /** Like [[Dataset.ofLongs]] with one partition. */
  def ofLongs(values: Array[Long]): Dataset[Long] =
    Dataset.ofLongs(values)

  /** Like [[Dataset.ofLongs]]. */
  def ofLongs(values: Array[Long], numPartitions: Int): Dataset[Long] =
    Dataset.ofLongs(values, numPartitions)

  /** Like [[Dataset.ofBools]] with one partition. */
  def ofBools(values: Array[Boolean]): Dataset[Boolean] =
    Dataset.ofBools(values)

  /** Like [[Dataset.ofBools]]. */
  def ofBools(values: Array[Boolean], numPartitions: Int): Dataset[Boolean] =
    Dataset.ofBools(values, numPartitions)

  /** Like [[Dataset.ofStrings]] with one partition. */
  def ofStrings(values: Array[String]): Dataset[String] =
    Dataset.ofStrings(values)

  /** Like [[Dataset.ofStrings]]. */
  def ofStrings(values: Array[String], numPartitions: Int): Dataset[String] =
    Dataset.ofStrings(values, numPartitions)

  /** Like [[Dataset.ofDoubles]] with one partition. */
  def ofDoubles(values: Array[Double]): Dataset[Double] =
    Dataset.ofDoubles(values)

  /** Like [[Dataset.ofDoubles]]. */
  def ofDoubles(values: Array[Double], numPartitions: Int): Dataset[Double] =
    Dataset.ofDoubles(values, numPartitions)

  /** Like [[Dataset.ofFloats]] with one partition. */
  def ofFloats(values: Array[Float]): Dataset[Float] =
    Dataset.ofFloats(values)

  /** Like [[Dataset.ofFloats]]. */
  def ofFloats(values: Array[Float], numPartitions: Int): Dataset[Float] =
    Dataset.ofFloats(values, numPartitions)

  /** Like [[Dataset.ofIntPairs]] with one partition. */
  def ofIntPairs(keys: Array[Int], values: Array[Int]): Dataset[(Int, Int)] =
    Dataset.ofIntPairs(keys, values)

  /** Like [[Dataset.ofIntPairs]]. */
  def ofIntPairs(
      keys: Array[Int],
      values: Array[Int],
      numPartitions: Int,
  ): Dataset[(Int, Int)] =
    Dataset.ofIntPairs(keys, values, numPartitions)

  /** Like [[Dataset.fromColumns]] with one partition. */
  def fromColumns(columns: Vector[Column]): Dataset[Row] =
    Dataset.fromColumns(columns)

  /** Like [[Dataset.fromColumns]]. */
  def fromColumns(columns: Vector[Column], numPartitions: Int): Dataset[Row] =
    Dataset.fromColumns(columns, numPartitions)

  /** Like [[Dataset.ofColumns]] with one partition. */
  private[scarlet] def ofColumns(inputs: Vector[WideInput]): Dataset[Row] =
    Dataset.ofColumns(inputs)

  /** Like [[Dataset.ofColumns]]. */
  private[scarlet] def ofColumns(
      inputs: Vector[WideInput],
      numPartitions: Int,
  ): Dataset[Row] =
    Dataset.ofColumns(inputs, numPartitions)

  /** Like [[Dataset.ofLongPairs]] with one partition. */
  def ofLongPairs(keys: Array[Long], values: Array[Long]): Dataset[(Long, Long)] =
    Dataset.ofLongPairs(keys, values)

  /** Like [[Dataset.ofLongPairs]]. */
  def ofLongPairs(
      keys: Array[Long],
      values: Array[Long],
      numPartitions: Int,
  ): Dataset[(Long, Long)] =
    Dataset.ofLongPairs(keys, values, numPartitions)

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
  private[scarlet] type RuntimeFactory = (EngineConfig, Option[ExecutorService]) => EngineRuntime

  // Installed once by the execution module's initialization; absent when that module is not on
  // the classpath, which engine creation reports.
  private val runtimeFactory = new AtomicReference[Option[RuntimeFactory]](None)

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
