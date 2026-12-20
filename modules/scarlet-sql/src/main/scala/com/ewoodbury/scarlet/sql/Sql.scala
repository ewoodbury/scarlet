package com.ewoodbury.scarlet.sql

import com.ewoodbury.scarlet.api.DistCollection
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
   * Like [[run]], but the binding runs under per-query `options` — a memory limit, spill caps, a
   * timeout, and a cooperative cancellation token. A scalar aggregate this computes sees the
   * options; a row result's later action must carry its own options, since the binding ends when
   * this returns.
   */
  def run(
      statement: String,
      tables: Map[String, DistCollection[WideRow]],
      options: QueryOptions,
  ): SqlResult =
    require(statement.nonEmpty, "sql must not be empty")
    QueryOptions.using(options)(SqlBind(SqlConvert.run(statement, tables)))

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
