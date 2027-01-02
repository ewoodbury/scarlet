package com.ewoodbury.scarlet.sql

import scala.deriving.Mirror

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.api.internal.{EngineCatalog, Products, RetainedQueryOptions}
import com.ewoodbury.scarlet.core.internal.ScarletFailure
import com.ewoodbury.scarlet.core.{QueryOptions, Row}
import com.ewoodbury.scarlet.javaapi.sql.SqlFunctions
import com.ewoodbury.scarlet.sql.internal.{Preload, SqlBind, SqlConvert, SqlParams}

/** A converted statement. A scalar carries the rows the aggregate read. */
enum QueryResult:
  /** A scalar aggregate. `None` is SQL NULL: `sum`/`min`/`max` over an empty input. */
  case Value private[scarlet] (result: Option[Long], private[scarlet] val rows: Dataset[Row])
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
 * Turns one SELECT into a collection.
 *
 * The parser dependency stays in this module. A statement outside the closed set throws, and the
 * message names the SQL construct.
 */
object Sql:

  Preload.start()

  /**
   * Parses `statement` once. Later [[PreparedQuery.run]] calls bind parameters without parsing
   * again.
   */
  def prepare(statement: String): PreparedQuery =
    PreparedQuery.prepare(statement)

  /** Runs `statement` over `tables`. */
  def run(statement: String, tables: Map[String, Dataset[Row]]): QueryResult =
    if statement.isEmpty then
      throw ScarletFailure.user("requirement failed: sql must not be empty")
    SqlBind(SqlConvert.run(statement, tables))

  /**
   * Like [[run]], binding each `?` from `params` in index order under per-query `options` — a
   * memory limit, spill caps, a timeout, and a cooperative cancellation token. A value is compared
   * as data. It is not parsed as SQL. The count must match the placeholders. A scalar aggregate
   * this computes sees the options. The returned row result retains them: its later no-options
   * actions run under the same options unless the action is given explicit options, which
   * override. Retention follows the plan instance: a later transformation returns a new collection
   * over a new plan and does not retain, and [[explain]] runs nothing, so options never change it.
   */
  def run(
      statement: String,
      tables: Map[String, Dataset[Row]],
      params: Seq[SqlParam],
      options: QueryOptions,
  ): QueryResult =
    withParams(statement, params) {
      val result = QueryOptions.using(options)(SqlBind(SqlConvert.run(statement, tables)))
      result match
        case QueryResult.Rows(rows) =>
          RetainedQueryOptions.attach(rows.plan, options)
          result
        case scalar => scalar
    }

  /** Runs `statement` with one engine's user functions active during binding. */
  private[scarlet] def runWithFunctions(
      statement: String,
      tables: Map[String, Dataset[Row]],
      functions: SqlFunctions,
      params: Seq[SqlParam],
      options: QueryOptions,
  ): QueryResult =
    runWithFunctions(statement, tables, functions, params, options, None)

  private[scarlet] def runWithFunctions(
      statement: String,
      tables: Map[String, Dataset[Row]],
      functions: SqlFunctions,
      params: Seq[SqlParam],
      options: QueryOptions,
      catalog: Option[EngineCatalog],
  ): QueryResult =
    withParams(statement, params) {
      val result =
        QueryOptions.using(options)(
          SqlBind(SqlConvert.runWithFunctions(statement, tables, functions, catalog)),
        )
      result match
        case QueryResult.Rows(rows) =>
          RetainedQueryOptions.attach(rows.plan, options)
          result
        case scalar => scalar
    }

  /** Like [[runWithFunctions]] without parameters and options. */
  private[scarlet] def runWithFunctions(
      statement: String,
      tables: Map[String, Dataset[Row]],
      functions: SqlFunctions,
  ): QueryResult =
    runWithFunctions(statement, tables, functions, None)

  private[scarlet] def runWithFunctions(
      statement: String,
      tables: Map[String, Dataset[Row]],
      functions: SqlFunctions,
      catalog: Option[EngineCatalog],
  ): QueryResult =
    if statement.isEmpty then
      throw ScarletFailure.user("requirement failed: sql must not be empty")
    SqlBind(SqlConvert.runWithFunctions(statement, tables, functions, catalog))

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

  /** Like [[explain]], with one engine's user functions active during binding. */
  private[scarlet] def explainWithFunctions(
      statement: String,
      tables: Map[String, Dataset[Row]],
      functions: SqlFunctions,
      params: Seq[SqlParam],
  ): String =
    explainWithFunctions(statement, tables, functions, params, None)

  private[scarlet] def explainWithFunctions(
      statement: String,
      tables: Map[String, Dataset[Row]],
      functions: SqlFunctions,
      params: Seq[SqlParam],
      catalog: Option[EngineCatalog],
  ): String =
    withParams(statement, params) {
      SqlConvert.explainableWithFunctions(statement, tables, functions, catalog).explain()
    }

  private def withParams[A](statement: String, params: Seq[SqlParam])(body: => A): A =
    if statement.isEmpty then
      throw ScarletFailure.user("requirement failed: sql must not be empty")
    SqlParams.checked(statement, params)(body)
