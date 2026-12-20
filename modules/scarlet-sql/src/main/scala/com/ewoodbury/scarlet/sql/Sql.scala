package com.ewoodbury.scarlet.sql

import com.ewoodbury.scarlet.api.{DistCollection, RetainedQueryOptions, ScarletEngine}
import com.ewoodbury.scarlet.core.{Plan, QueryOptions, WideRow}

/** A converted statement. A scalar carries the plan the aggregate read. */
enum SqlResult:
  case Value(result: Long, plan: Plan[WideRow])
  case Rows(rows: DistCollection[WideRow])

/**
 * Turns one SELECT into the wide builders.
 *
 * The parser dependency stays in this module. A statement outside the closed set throws, and the
 * message names the node.
 */
object Sql:

  def run(statement: String, tables: Map[String, DistCollection[WideRow]]): SqlResult =
    require(statement.nonEmpty, "sql must not be empty")
    SqlBind(SqlConvert.run(statement, tables))

  /**
   * Like [[run]], but the statement binds — and a scalar aggregate computes — under `engine`'s
   * conf and runtime, without touching the process globals. A row result's later action runs
   * through the static facade unless it runs under `engine.scoped`.
   */
  def run(
      engine: ScarletEngine,
      statement: String,
      tables: Map[String, DistCollection[WideRow]],
  ): SqlResult =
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
      tables: Map[String, DistCollection[WideRow]],
      options: QueryOptions,
  ): SqlResult =
    require(statement.nonEmpty, "sql must not be empty")
    val result = QueryOptions.using(options)(SqlBind(SqlConvert.run(statement, tables)))
    result match
      case SqlResult.Rows(rows) =>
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
      tables: Map[String, DistCollection[WideRow]],
      options: QueryOptions,
  ): SqlResult =
    engine.scoped(run(statement, tables, options))

  /**
   * Introspection: Returns the stable, readable description of what `statement` will run — the
   * plan, and the path the planner chooses for it (columnar with its physical operator tree, or
   * row fallback with the refusal reason). This executes nothing: no action runs. A statement
   * whose result is a scalar describes the plan of the rows its aggregate reads; the fold is an
   * action on those rows, not a plan node.
   */
  def explain(statement: String, tables: Map[String, DistCollection[WideRow]]): String =
    require(statement.nonEmpty, "sql must not be empty")
    SqlConvert.explainable(statement, tables).explain()

  /** Like [[explain]], planned under `engine`'s conf. */
  def explain(
      engine: ScarletEngine,
      statement: String,
      tables: Map[String, DistCollection[WideRow]],
  ): String =
    engine.scoped(explain(statement, tables))
