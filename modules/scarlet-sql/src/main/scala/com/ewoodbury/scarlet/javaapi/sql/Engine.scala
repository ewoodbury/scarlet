package com.ewoodbury.scarlet.javaapi.sql

import java.util.concurrent.ExecutorService

import com.ewoodbury.scarlet.core.QueryOptions as CoreQueryOptions
import com.ewoodbury.scarlet.javaapi.internal.{QueryOptionsHandles, ScarletEngineHandles}
import com.ewoodbury.scarlet.javaapi.sql.internal.SqlAccess
import com.ewoodbury.scarlet.javaapi.{QueryOptions, ScarletEngine, Table}
import com.ewoodbury.scarlet.sql.Sql as ScalaSql

/**
 * Java entry that owns one engine and runs SQL on it.
 *
 * The api module cannot return a SQL result without a dependency cycle, so `sql` and `explain`
 * live here, in the sql module, and delegate to [[Sql]]. [[ScarletEngine]] stays the table-action
 * handle. [[Sql.run]] stays for callers that already hold an engine.
 *
 * {{{
 * try (var engine = Engine.create()) {
 *   var res = engine.sql("select customer from orders", tables);
 * }
 * }}}
 */
final class Engine private (private val engine: ScarletEngine) extends AutoCloseable:

  /**
   * Parses `sql` once. Later [[PreparedQuery.run]] calls bind parameters without parsing again.
   * Row actions on a result use this engine.
   */
  def prepare(sql: String): PreparedQuery =
    val bound = ScarletEngineHandles.engine(engine)
    new PreparedQuery(
      com.ewoodbury.scarlet.sql.PreparedQuery.prepare(bound, sql),
      Some(bound),
    )

  private def bound: com.ewoodbury.scarlet.api.ScarletEngine =
    ScarletEngineHandles.engine(engine)

  /** Runs `sql` over `tables` on this engine. Row actions on the result use this engine too. */
  def sql(sql: String, tables: java.util.Map[String, Table]): QueryResult =
    new QueryResult(
      bound.scoped(ScalaSql.run(sql, SqlAccess.tables(tables))),
      Some(bound),
    )

  /** Like [[sql]], binding each `?` from `params`. */
  def sql(
      sql: String,
      tables: java.util.Map[String, Table],
      params: java.util.List[?],
  ): QueryResult =
    new QueryResult(
      bound.scoped(
        ScalaSql.run(sql, SqlAccess.tables(tables), SqlAccess.params(params), CoreQueryOptions()),
      ),
      Some(bound),
    )

  /** Like [[sql]] with per-query `options`. */
  def sql(
      sql: String,
      tables: java.util.Map[String, Table],
      options: QueryOptions,
  ): QueryResult =
    new QueryResult(
      bound.scoped(
        ScalaSql.run(
          sql,
          SqlAccess.tables(tables),
          Seq.empty,
          QueryOptionsHandles.options(options),
        ),
      ),
      Some(bound),
    )

  /** Like [[sql]], binding each `?` from `params` with per-query `options`. */
  def sql(
      sql: String,
      tables: java.util.Map[String, Table],
      params: java.util.List[?],
      options: QueryOptions,
  ): QueryResult =
    new QueryResult(
      bound.scoped(
        ScalaSql.run(
          sql,
          SqlAccess.tables(tables),
          SqlAccess.params(params),
          QueryOptionsHandles.options(options),
        ),
      ),
      Some(bound),
    )

  /** The stable description of what `sql` will run. Executes nothing. */
  def explain(sql: String, tables: java.util.Map[String, Table]): String =
    bound.scoped(ScalaSql.explain(sql, SqlAccess.tables(tables)))

  /** Like [[explain]], with `params` bound. The description shows the bound values. */
  def explain(
      sql: String,
      tables: java.util.Map[String, Table],
      params: java.util.List[?],
  ): String =
    bound.scoped(ScalaSql.explain(sql, SqlAccess.tables(tables), SqlAccess.params(params)))

  /** Shuts this engine down. Idempotent. */
  override def close(): Unit =
    engine.close()

object Engine:

  /** An engine over the default conf. It owns its row scheduler and morsel pool. */
  def create(): Engine =
    new Engine(ScarletEngine.create())

  /**
   * An engine that borrows `executor` for row tasks. The pool keeps running after
   * [[Engine.close]].
   */
  def create(executor: ExecutorService): Engine =
    new Engine(ScarletEngine.create(executor))
