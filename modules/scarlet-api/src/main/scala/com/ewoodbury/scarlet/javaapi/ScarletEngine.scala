package com.ewoodbury.scarlet.javaapi

import java.lang.invoke.MethodHandles
import java.util.concurrent.ExecutorService

import com.ewoodbury.scarlet.api.ScarletEngine as Engine
import com.ewoodbury.scarlet.core.{EngineConfig, Row as CoreRow}

/**
 * A Java-friendly handle on one [[com.ewoodbury.scarlet.api.ScarletEngine]]: the same isolated
 * engine with its own conf and runtime, with Java types at every boundary. Build tables with
 * [[Table]], run actions here, and read SQL results through
 * `com.ewoodbury.scarlet.javaapi.sql.Sql`.
 *
 * Create one with `ScarletEngine.create` and close it with [[close]] in a `try`/`finally`; an
 * action after close fails with `IllegalStateException`. A pool passed to `create` is borrowed:
 * the engine leaves it running when it closes.
 */
final class ScarletEngine private[javaapi] (private val engine: Engine)
    extends java.lang.AutoCloseable:

  /**
   * Action: the count of `table`'s rows, run under this engine's conf and runtime. Fails with
   * `IllegalStateException` after [[close]].
   */
  def count(table: Table): Long =
    engine.count(Table.Access.collection(table))

  /** Like [[count]], with per-query `options` applied to this action only. */
  def count(table: Table, options: QueryOptions): Long =
    engine.count(Table.Access.collection(table), QueryOptions.Access.options(options))

  /**
   * Action: collects `table`'s rows and returns them as one array of [[Row]], in the engine's
   * deterministic row order. Fails with `IllegalStateException` after [[close]].
   */
  def collect(table: Table): Array[Row] =
    engine.collect(Table.Access.collection(table)).toArray.map(row => Row.fromCore(row))

  /** Like [[collect]], with per-query `options` applied to this action only. */
  def collect(table: Table, options: QueryOptions): Array[Row] =
    engine
      .collect(Table.Access.collection(table), QueryOptions.Access.options(options))
      .toArray
      .map(row => Row.fromCore(row))

  /**
   * Action: opens a closeable [[Cursor]] over `table`'s result partitions as columnar [[Batch]]
   * views. Close the cursor when done. Fails with `IllegalStateException` after [[close]].
   */
  def openCursor(table: Table): Cursor =
    new Cursor(engine.openColumns(Table.Access.collection(table)))

  /** Like [[openCursor]], with per-query `options` applied to this run only. */
  def openCursor(table: Table, options: QueryOptions): Cursor =
    new Cursor(
      engine.openColumns(Table.Access.collection(table), QueryOptions.Access.options(options)),
    )

  /**
   * Action: collects `table` and returns the rows together with the metrics of that run.
   */
  def collectMeasured(table: Table): Measured[Array[Row]] =
    val measured = engine.collectMeasured(Table.Access.collection(table))
    new Measured(rowsOf(measured.result), new ExecutionMetrics(measured.metrics))

  /** Action: the count of `table`'s rows, together with the metrics of that run. */
  def countMeasured(table: Table): Measured[java.lang.Long] =
    val measured = engine.countMeasured(Table.Access.collection(table))
    new Measured(java.lang.Long.valueOf(measured.result), new ExecutionMetrics(measured.metrics))

  private def rowsOf(rows: Iterable[CoreRow]): Array[Row] =
    rows.toArray.map(row => Row.fromCore(row))

  /**
   * Introspection: the stable description of what `table` will run. Executes nothing. Fails with
   * `IllegalStateException` after [[close]].
   */
  def explain(table: Table): String =
    engine.explain(Table.Access.collection(table))

  /** True once [[close]] has run; every action then fails with `IllegalStateException`. */
  def isClosed(): Boolean =
    engine.isClosed

  /**
   * Shuts the engine's owned pools down. A pool the host passed to `create` keeps running.
   * Idempotent: a second call does nothing.
   */
  override def close(): Unit =
    engine.close()

object ScarletEngine:

  /**
   * Internal bridge for javaapi subpackages. A Scala read of `engine` from this companion would
   * emit a public accessor, so this uses a `MethodHandles` getter.
   */
  private[javaapi] object Access:
    private val engineGetter =
      val lookup = MethodHandles.privateLookupIn(classOf[ScarletEngine], MethodHandles.lookup())
      lookup.findGetter(classOf[ScarletEngine], "engine", classOf[Engine])

    def engine(handle: ScarletEngine): Engine =
      engineGetter.invoke(handle) match
        case found: Engine => found
        case _ => throw new IllegalStateException("a ScarletEngine is missing its engine")

  /**
   * Creates an engine over the default conf (four worker threads, 8192-row batches); it owns its
   * row scheduler and morsel pool.
   */
  def create(): ScarletEngine =
    new ScarletEngine(Engine(EngineConfig()))

  /** Creates an engine with `threadPoolSize` worker threads; it owns its pools. */
  def create(threadPoolSize: Int): ScarletEngine =
    new ScarletEngine(Engine(EngineConfig(threadPoolSize = threadPoolSize)))

  /**
   * Creates an engine with `threadPoolSize` worker threads and `columnarBatchSize`-row columnar
   * batches; it owns its pools.
   */
  def create(threadPoolSize: Int, columnarBatchSize: Int): ScarletEngine =
    new ScarletEngine(
      Engine(
        EngineConfig(threadPoolSize = threadPoolSize, columnarBatchSize = columnarBatchSize),
      ),
    )

  /**
   * Creates an engine that borrows `executor`: its row tasks run on that pool and the pool keeps
   * running when the engine closes. The engine still owns its morsel pool.
   */
  def create(executor: ExecutorService): ScarletEngine =
    new ScarletEngine(Engine(EngineConfig(), executor))

  /**
   * Like `create(executor)`, with `threadPoolSize`-worker morsel pools sized from the conf the
   * engine owns.
   */
  def create(threadPoolSize: Int, executor: ExecutorService): ScarletEngine =
    new ScarletEngine(Engine(EngineConfig(threadPoolSize = threadPoolSize), executor))
