package com.ewoodbury.scarlet.javaapi

import java.lang.invoke.MethodHandles
import java.util.concurrent.ExecutorService

import com.ewoodbury.scarlet.api.ScarletEngine as Engine
import com.ewoodbury.scarlet.api.internal.ScarletEngineAccess
import com.ewoodbury.scarlet.core.Row as CoreRow
import com.ewoodbury.scarlet.core.internal.EngineOptionsAccess
import com.ewoodbury.scarlet.javaapi.internal.{
  EngineOptionsHandles,
  QueryOptionsHandles,
  ScarletEngineHandles,
  TableHandles,
}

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
    engine.count(TableHandles.collection(table))

  /** Like [[count]], with per-query `options` applied to this action only. */
  def count(table: Table, options: QueryOptions): Long =
    engine.count(TableHandles.collection(table), QueryOptionsHandles.options(options))

  /**
   * Action: collects `table`'s rows and returns them as one array of [[Row]], in the engine's
   * deterministic row order. Fails with `IllegalStateException` after [[close]].
   */
  def collect(table: Table): Array[Row] =
    Row.fromBatches(engine.collectColumns(TableHandles.collection(table)))

  /** Like [[collect]], with per-query `options` applied to this action only. */
  def collect(table: Table, options: QueryOptions): Array[Row] =
    Row.fromBatches(
      engine.collectColumns(TableHandles.collection(table), QueryOptionsHandles.options(options)),
    )

  /**
   * Action: opens a closeable [[Cursor]] over `table`'s result partitions as columnar [[Batch]]
   * views. Close the cursor when done. Fails with `IllegalStateException` after [[close]].
   */
  def openCursor(table: Table): Cursor =
    new Cursor(engine.openColumns(TableHandles.collection(table)))

  /** Like [[openCursor]], with per-query `options` applied to this run only. */
  def openCursor(table: Table, options: QueryOptions): Cursor =
    new Cursor(
      engine.openColumns(TableHandles.collection(table), QueryOptionsHandles.options(options)),
    )

  /**
   * Action: collects `table` and returns the rows together with the metrics of that run.
   */
  def collectMeasured(table: Table): Measured[Array[Row]] =
    val measured = engine.collectMeasured(TableHandles.collection(table))
    new Measured(rowsOf(measured.result), new ExecutionMetrics(measured.metrics))

  /** Action: the count of `table`'s rows, together with the metrics of that run. */
  def countMeasured(table: Table): Measured[java.lang.Long] =
    val measured = engine.countMeasured(TableHandles.collection(table))
    new Measured(java.lang.Long.valueOf(measured.result), new ExecutionMetrics(measured.metrics))

  private def rowsOf(rows: Iterable[CoreRow]): Array[Row] =
    rows.toArray.map(row => Row.fromCore(row))

  /**
   * Introspection: the stable description of what `table` will run. Executes nothing. Fails with
   * `IllegalStateException` after [[close]].
   */
  def explain(table: Table): String =
    engine.explain(TableHandles.collection(table))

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
  ScarletEngineHandles.install(MethodHandles.lookup())

  private[scarlet] def fromApi(engine: Engine): ScarletEngine =
    new ScarletEngine(engine)

  /**
   * Creates an engine over the default conf (four worker threads, 8192-row batches, spilling on
   * with the default disk cap); it owns its row scheduler and morsel pool.
   */
  def create(): ScarletEngine =
    new ScarletEngine(
      ScarletEngineAccess(EngineOptionsAccess.config(com.ewoodbury.scarlet.core.EngineOptions())),
    )

  /** Creates an engine with `options`; it owns its pools. */
  def create(options: EngineOptions): ScarletEngine =
    val core = EngineOptionsHandles.options(options)
    new ScarletEngine(ScarletEngineAccess(EngineOptionsAccess.config(core)))

  /**
   * Creates an engine that borrows `executor`: its row tasks run on that pool and the pool keeps
   * running when the engine closes. The engine still owns its morsel pool.
   */
  def create(executor: ExecutorService): ScarletEngine =
    new ScarletEngine(
      ScarletEngineAccess(
        EngineOptionsAccess.config(com.ewoodbury.scarlet.core.EngineOptions()),
        executor,
      ),
    )
