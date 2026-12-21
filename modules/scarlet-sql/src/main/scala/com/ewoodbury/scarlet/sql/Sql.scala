package com.ewoodbury.scarlet.sql

import scala.annotation.targetName
import scala.deriving.Mirror

import com.ewoodbury.scarlet.api.{Dataset, Products, RetainedQueryOptions, ScarletEngine}
import com.ewoodbury.scarlet.core.{Plan, QueryOptions, Row, ScarletFailure, TableSource}

/**
 * A SQL input: an already materialized wide collection, or a lazy
 * [[com.ewoodbury.scarlet.core.TableSource]].
 *
 * Existing [[Sql.run]] overloads keep `Map[String, Dataset[Row]]`. Use this when one statement
 * mixes the two, and the [[com.ewoodbury.scarlet.core.TableSource]] overloads when every input is
 * a source.
 */
enum SqlTable:
  case Rows(rows: Dataset[Row])
  case Source(source: TableSource)

/** A converted statement. A scalar carries the plan the aggregate read. */
enum QueryResult:
  case Value private[scarlet] (result: Long, private[scarlet] val plan: Plan[Row])
  case Rows(rows: Dataset[Row])

  /**
   * Reads each row as case class `A`. Columns match field names, in any order. The read runs under
   * options retained by the SQL run that produced this result. A scalar result is refused.
   */
  inline def as[A <: Product](using Mirror.ProductOf[A]): List[A] =
    Products.read(QueryResult.rowsOf(this))

object QueryResult:

  private def rowsOf(result: QueryResult): Dataset[Row] =
    result match
      case Rows(rows) => rows
      case Value(_, _) =>
        throw ScarletFailure.user("this result is a scalar; as needs a row result")

/**
 * Turns one SELECT into the wide builders.
 *
 * The parser dependency stays in this module. A statement outside the closed set throws, and the
 * message names the SQL construct.
 */
object Sql:

  /**
   * Parses `statement` once. Later [[PreparedQuery.run]] calls bind parameters without parsing
   * again.
   */
  def prepare(statement: String): PreparedQuery =
    PreparedQuery.prepare(statement)

  def run(statement: String, tables: Map[String, Dataset[Row]]): QueryResult =
    if statement.isEmpty then
      throw ScarletFailure.user("requirement failed: sql must not be empty")
    SqlBind(SqlConvert.run(statement, tables))

  /**
   * Like [[run]], but the statement binds — and a scalar aggregate computes — under `engine`'s
   * conf and runtime, without touching the process globals. A row result's later action runs
   * through the static facade unless it runs under `engine.scoped`.
   */
  def run(
      engine: ScarletEngine,
      statement: String,
      tables: Map[String, Dataset[Row]],
  ): QueryResult =
    engine.scoped(run(statement, tables))

  /**
   * Like [[run]], but the binding runs under per-query `options` — a memory limit, spill caps, a
   * timeout, and a cooperative cancellation token. A scalar aggregate this computes sees the
   * options. The returned row result retains them: its later no-options actions — `collect()`,
   * `count()`, `collectMeasured()`, `countMeasured()`, and the other actions on that collection —
   * run under the same options, unless the action is given explicit options, which override.
   * Retention follows the plan instance: a later transformation returns a new collection over a
   * new plan and does not retain, and [[explain]] runs nothing, so options never change it.
   */
  def run(
      statement: String,
      tables: Map[String, Dataset[Row]],
      options: QueryOptions,
  ): QueryResult =
    if statement.isEmpty then
      throw ScarletFailure.user("requirement failed: sql must not be empty")
    val result = QueryOptions.using(options)(SqlBind(SqlConvert.run(statement, tables)))
    result match
      case QueryResult.Rows(rows) =>
        RetainedQueryOptions.attach(rows.plan, options)
        result
      case scalar => scalar

  /**
   * Like [[run]] with per-query `options`, under `engine`'s conf and runtime. The row result
   * retains `options` as the options-taking [[run]] does.
   */
  def run(
      engine: ScarletEngine,
      statement: String,
      tables: Map[String, Dataset[Row]],
      options: QueryOptions,
  ): QueryResult =
    engine.scoped(run(statement, tables, options))

  /**
   * Like [[run]], binding each `?` from `params` in index order. A value is compared as data. It
   * is not parsed as SQL. The count must match the placeholders.
   */
  def run(
      statement: String,
      tables: Map[String, Dataset[Row]],
      params: Seq[SqlParam],
  ): QueryResult =
    withParams(statement, params)(run(statement, tables))

  /** Like [[run]] with `params`, under per-query `options`. */
  def run(
      statement: String,
      tables: Map[String, Dataset[Row]],
      params: Seq[SqlParam],
      options: QueryOptions,
  ): QueryResult =
    withParams(statement, params)(run(statement, tables, options))

  /** Like [[run]] with `params`, under `engine`. */
  def run(
      engine: ScarletEngine,
      statement: String,
      tables: Map[String, Dataset[Row]],
      params: Seq[SqlParam],
  ): QueryResult =
    engine.scoped(run(statement, tables, params))

  /** Like [[run]] with `params` and `options`, under `engine`. */
  def run(
      engine: ScarletEngine,
      statement: String,
      tables: Map[String, Dataset[Row]],
      params: Seq[SqlParam],
      options: QueryOptions,
  ): QueryResult =
    engine.scoped(run(statement, tables, params, options))

  /**
   * Introspection: Returns the stable, readable description of what `statement` will run — the
   * plan, and the path the planner chooses for it (columnar with its physical operator tree, or
   * row fallback with the refusal reason). This executes nothing: no action runs. A statement
   * whose result is a scalar describes the plan of the rows its aggregate reads; the fold is an
   * action on those rows, not a plan node.
   */
  def explain(statement: String, tables: Map[String, Dataset[Row]]): String =
    if statement.isEmpty then
      throw ScarletFailure.user("requirement failed: sql must not be empty")
    SqlConvert.explainable(statement, tables).explain()

  /**
   * Like [[explain]], with `params` bound the same way [[run]] binds them. The description shows
   * those bound values. It does not leave `?` in the plan.
   */
  def explain(
      statement: String,
      tables: Map[String, Dataset[Row]],
      params: Seq[SqlParam],
  ): String =
    withParams(statement, params)(explain(statement, tables))

  /** Like [[explain]], planned under `engine`'s conf. */
  def explain(
      engine: ScarletEngine,
      statement: String,
      tables: Map[String, Dataset[Row]],
  ): String =
    engine.scoped(explain(statement, tables))

  /** Like [[explain]] with `params`, planned under `engine`'s conf. */
  def explain(
      engine: ScarletEngine,
      statement: String,
      tables: Map[String, Dataset[Row]],
      params: Seq[SqlParam],
  ): String =
    engine.scoped(explain(statement, tables, params))

  /**
   * Like [[run]], with every table a lazy [[com.ewoodbury.scarlet.core.TableSource]]. Existing
   * signatures are unchanged. `Map` erases, so each new overload has its own bytecode name; Scala
   * callers still write `run`.
   */
  @targetName("runSources")
  def run(statement: String, tables: Map[String, TableSource]): QueryResult =
    run(statement, collections(tables))

  /**
   * Like [[run]] with per-query `options`, with every table a lazy
   * [[com.ewoodbury.scarlet.core.TableSource]].
   */
  @targetName("runSourcesWithOptions")
  def run(
      statement: String,
      tables: Map[String, TableSource],
      options: QueryOptions,
  ): QueryResult =
    run(statement, collections(tables), options)

  /**
   * Like [[run]] under `engine`, with every table a lazy
   * [[com.ewoodbury.scarlet.core.TableSource]].
   */
  @targetName("runSourcesOnEngine")
  def run(
      engine: ScarletEngine,
      statement: String,
      tables: Map[String, TableSource],
  ): QueryResult =
    engine.scoped(run(statement, tables))

  /**
   * Like [[run]] with `options` under `engine`, with every table a lazy
   * [[com.ewoodbury.scarlet.core.TableSource]].
   */
  @targetName("runSourcesOnEngineWithOptions")
  def run(
      engine: ScarletEngine,
      statement: String,
      tables: Map[String, TableSource],
      options: QueryOptions,
  ): QueryResult =
    engine.scoped(run(statement, tables, options))

  /**
   * Like [[explain]], with every table a lazy [[com.ewoodbury.scarlet.core.TableSource]]. This
   * executes nothing.
   */
  @targetName("explainSources")
  def explain(statement: String, tables: Map[String, TableSource]): String =
    explain(statement, collections(tables))

  /**
   * Like [[explain]] under `engine`, with every table a lazy
   * [[com.ewoodbury.scarlet.core.TableSource]].
   */
  @targetName("explainSourcesOnEngine")
  def explain(
      engine: ScarletEngine,
      statement: String,
      tables: Map[String, TableSource],
  ): String =
    engine.scoped(explain(statement, tables))

  /**
   * Like [[run]], mixing materialized collections and lazy sources in one map. A [[SqlTable.Rows]]
   * value keeps that collection; a [[SqlTable.Source]] value becomes
   * [[com.ewoodbury.scarlet.api.Dataset.fromSource]].
   */
  @targetName("runMixed")
  def run(statement: String, tables: Map[String, SqlTable]): QueryResult =
    run(statement, mixed(tables))

  /** Like [[run]] with per-query `options`, mixing collections and sources. */
  @targetName("runMixedWithOptions")
  def run(
      statement: String,
      tables: Map[String, SqlTable],
      options: QueryOptions,
  ): QueryResult =
    run(statement, mixed(tables), options)

  /** Like [[explain]], mixing collections and sources. This executes nothing. */
  @targetName("explainMixed")
  def explain(statement: String, tables: Map[String, SqlTable]): String =
    explain(statement, mixed(tables))

  private def withParams[A](statement: String, params: Seq[SqlParam])(body: => A): A =
    if statement.isEmpty then
      throw ScarletFailure.user("requirement failed: sql must not be empty")
    SqlParams.checked(statement, params)(body)

  private def collections(
      tables: Map[String, TableSource],
  ): Map[String, Dataset[Row]] =
    tables.map((name, source) => name -> Dataset.fromSource(source))

  private def mixed(tables: Map[String, SqlTable]): Map[String, Dataset[Row]] =
    tables.map { (name, table) =>
      val rows = table match
        case SqlTable.Rows(found) => found
        case SqlTable.Source(source) => Dataset.fromSource(source)
      name -> rows
    }
