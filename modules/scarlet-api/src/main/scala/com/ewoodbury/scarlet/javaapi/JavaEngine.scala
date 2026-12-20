package com.ewoodbury.scarlet.javaapi

import java.util.concurrent.ExecutorService

import com.ewoodbury.scarlet.api.ScarletEngine
import com.ewoodbury.scarlet.core.ScarletConf

/**
 * A Java-friendly handle on one [[com.ewoodbury.scarlet.api.ScarletEngine]]: the same isolated
 * engine with its own conf and runtime, with Java types at every boundary. Build tables with
 * [[JavaTable]], run actions here, and read SQL results through
 * `com.ewoodbury.scarlet.javaapi.sql.JavaSql`.
 *
 * Create one with `JavaEngine.create` and close it with [[close]] in a `try`/`finally`; an action
 * after close fails with `IllegalStateException`. A pool passed to `create` is borrowed: the
 * engine leaves it running when it closes.
 */
final class JavaEngine private[javaapi] (private[javaapi] val engine: ScarletEngine)
    extends java.lang.AutoCloseable:

  /**
   * Action: the count of `table`'s rows, run under this engine's conf and runtime. Fails with
   * `IllegalStateException` after [[close]].
   */
  def count(table: JavaTable): Long =
    engine.count(table.collection)

  /** Like [[count]], with per-query `options` applied to this action only. */
  def count(table: JavaTable, options: JavaQueryOptions): Long =
    engine.count(table.collection, options.options)

  /**
   * Action: collects `table`'s rows and returns them as one array of [[JavaRow]], in the engine's
   * deterministic row order. Fails with `IllegalStateException` after [[close]].
   */
  def collect(table: JavaTable): Array[JavaRow] =
    engine.collect(table.collection).toArray.map(row => new JavaRow(row))

  /** Like [[collect]], with per-query `options` applied to this action only. */
  def collect(table: JavaTable, options: JavaQueryOptions): Array[JavaRow] =
    engine
      .collect(table.collection, options.options)
      .toArray
      .map(row => new JavaRow(row))

  /**
   * Action: opens a closeable [[JavaCursor]] over `table`'s result partitions as columnar
   * [[JavaBatch]] views. Close the cursor when done. Fails with `IllegalStateException` after
   * [[close]].
   */
  def openCursor(table: JavaTable): JavaCursor =
    new JavaCursor(engine.openColumns(table.collection))

  /** Like [[openCursor]], with per-query `options` applied to this run only. */
  def openCursor(table: JavaTable, options: JavaQueryOptions): JavaCursor =
    new JavaCursor(engine.openColumns(table.collection, options.options))

  /**
   * Introspection: the stable description of what `table` will run. Executes nothing. Fails with
   * `IllegalStateException` after [[close]].
   */
  def explain(table: JavaTable): String =
    engine.explain(table.collection)

  /** True once [[close]] has run; every action then fails with `IllegalStateException`. */
  def isClosed(): Boolean =
    engine.isClosed

  /**
   * Shuts the engine's owned pools down. A pool the host passed to `create` keeps running.
   * Idempotent: a second call does nothing.
   */
  override def close(): Unit =
    engine.close()

object JavaEngine:

  /**
   * Creates an engine over the default conf (four worker threads, 8192-row batches); it owns its
   * row scheduler and morsel pool.
   */
  def create(): JavaEngine =
    new JavaEngine(ScarletEngine(ScarletConf()))

  /** Creates an engine with `threadPoolSize` worker threads; it owns its pools. */
  def create(threadPoolSize: Int): JavaEngine =
    new JavaEngine(ScarletEngine(ScarletConf(threadPoolSize = threadPoolSize)))

  /**
   * Creates an engine with `threadPoolSize` worker threads and `columnarBatchSize`-row columnar
   * batches; it owns its pools.
   */
  def create(threadPoolSize: Int, columnarBatchSize: Int): JavaEngine =
    new JavaEngine(
      ScarletEngine(
        ScarletConf(threadPoolSize = threadPoolSize, columnarBatchSize = columnarBatchSize),
      ),
    )

  /**
   * Creates an engine that borrows `executor`: its row tasks run on that pool and the pool keeps
   * running when the engine closes. The engine still owns its morsel pool.
   */
  def create(executor: ExecutorService): JavaEngine =
    new JavaEngine(ScarletEngine(ScarletConf(), executor))

  /**
   * Like `create(executor)`, with `threadPoolSize`-worker morsel pools sized from the conf the
   * engine owns.
   */
  def create(threadPoolSize: Int, executor: ExecutorService): JavaEngine =
    new JavaEngine(ScarletEngine(ScarletConf(threadPoolSize = threadPoolSize), executor))
