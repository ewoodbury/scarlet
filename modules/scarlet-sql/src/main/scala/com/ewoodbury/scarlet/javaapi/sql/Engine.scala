package com.ewoodbury.scarlet.javaapi.sql

import java.util.concurrent.ExecutorService

import com.ewoodbury.scarlet.api.internal.ScarletEngineAccess
import com.ewoodbury.scarlet.core.QueryOptions as CoreQueryOptions
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.javaapi.internal.{QueryOptionsHandles, ScarletEngineHandles}
import com.ewoodbury.scarlet.javaapi.sql.internal.SqlAccess
import com.ewoodbury.scarlet.javaapi.{EngineOptions, QueryOptions, ScarletEngine, Table}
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
final class Engine private (
    private val engine: ScarletEngine,
    private val functions: SqlFunctions,
) extends AutoCloseable:

  /**
   * Parses `sql` once. Later [[PreparedQuery.run]] calls bind parameters without parsing again.
   * Row actions on a result use this engine.
   */
  def prepare(sql: String): PreparedQuery =
    val bound = ScarletEngineHandles.engine(engine)
    new PreparedQuery(
      com.ewoodbury.scarlet.sql.PreparedQuery.prepare(bound, sql, functions),
      Some(bound),
    )

  private def bound: com.ewoodbury.scarlet.api.ScarletEngine =
    ScarletEngineHandles.engine(engine)

  /** Runs `sql` over `tables` on this engine. Row actions on the result use this engine too. */
  def sql(sql: String, tables: java.util.Map[String, Table]): QueryResult =
    new QueryResult(
      bound.scoped(
        ScalaSql.runWithFunctions(sql, SqlAccess.tables(tables), functions, Some(bound.sqlCatalog)),
      ),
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
        ScalaSql.runWithFunctions(
          sql,
          SqlAccess.tables(tables),
          functions,
          SqlAccess.params(params),
          CoreQueryOptions(),
          Some(bound.sqlCatalog),
        ),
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
        ScalaSql.runWithFunctions(
          sql,
          SqlAccess.tables(tables),
          functions,
          Seq.empty,
          QueryOptionsHandles.options(options),
          Some(bound.sqlCatalog),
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
        ScalaSql.runWithFunctions(
          sql,
          SqlAccess.tables(tables),
          functions,
          SqlAccess.params(params),
          QueryOptionsHandles.options(options),
          Some(bound.sqlCatalog),
        ),
      ),
      Some(bound),
    )

  /** The stable description of what `sql` will run. Executes nothing. */
  def explain(sql: String, tables: java.util.Map[String, Table]): String =
    bound.scoped(
      ScalaSql.explainWithFunctions(
        sql,
        SqlAccess.tables(tables),
        functions,
        Seq.empty,
        Some(bound.sqlCatalog),
      ),
    )

  /** Like [[explain]], with `params` bound. The description shows the bound values. */
  def explain(
      sql: String,
      tables: java.util.Map[String, Table],
      params: java.util.List[?],
  ): String =
    bound.scoped(
      ScalaSql.explainWithFunctions(
        sql,
        SqlAccess.tables(tables),
        functions,
        SqlAccess.params(params),
        Some(bound.sqlCatalog),
      ),
    )

  /** Shuts this engine down. Idempotent. */
  override def close(): Unit =
    engine.close()

object Engine:

  /** An engine over the default conf. It owns its row scheduler and morsel pool. */
  def create(): Engine =
    new Engine(ScarletEngine.create(), SqlFunctions.empty)

  /** An engine with these options. It owns its pools. */
  def create(options: EngineOptions): Engine =
    new Engine(ScarletEngine.create(checked(options)), SqlFunctions.empty)

  /** An engine with these options and this immutable set of Java functions in its SQL. */
  def create(options: EngineOptions, functions: SqlFunctions): Engine =
    new Engine(ScarletEngine.create(checked(options)), checked(functions))

  /** An engine with this immutable set of Java functions available to its SQL. */
  def create(functions: SqlFunctions): Engine =
    new Engine(ScarletEngine.create(), checked(functions))

  /**
   * An engine that borrows `executor` for row tasks. The pool keeps running after
   * [[Engine.close]].
   */
  def create(executor: ExecutorService): Engine =
    new Engine(ScarletEngine.create(executor), SqlFunctions.empty)

  /** An engine with this immutable set of Java functions and a borrowed executor. */
  def create(executor: ExecutorService, functions: SqlFunctions): Engine =
    new Engine(ScarletEngine.create(executor), checked(functions))

  /** Internal test factory with an explicit engine configuration. */
  private[scarlet] def createWithConfig(
      config: EngineConfig,
      functions: SqlFunctions,
  ): Engine =
    new Engine(
      com.ewoodbury.scarlet.javaapi.ScarletEngine.fromApi(ScarletEngineAccess(config)),
      checked(functions),
    )

  private def checked(options: EngineOptions): EngineOptions =
    if options == null then throw new IllegalArgumentException("Engine options must not be null")
    else options

  private def checked(functions: SqlFunctions): SqlFunctions =
    if functions == null then throw new IllegalArgumentException("SQL functions must not be null")
    else functions
