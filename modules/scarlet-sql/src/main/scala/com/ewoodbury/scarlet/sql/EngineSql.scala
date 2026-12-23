package com.ewoodbury.scarlet.sql

import com.ewoodbury.scarlet.api.{Dataset, ScarletEngine}
import com.ewoodbury.scarlet.core.{QueryOptions, Row}

/**
 * SQL on the engine the caller already holds. Import `com.ewoodbury.scarlet.sql.*` (or this file's
 * extensions) and write `engine.sql(statement, tables)`. The parser stays in this module, so the
 * api jar does not depend on it.
 */
extension (engine: ScarletEngine)

  /** Parses `statement` once. Later runs stay on this engine and do not parse again. */
  def prepare(statement: String): PreparedQuery =
    PreparedQuery.prepare(engine, statement)

  /** Runs `statement` over `tables` under this engine's conf and runtime. */
  def sql(statement: String, tables: Map[String, Dataset[Row]]): QueryResult =
    engine.scoped(Sql.run(statement, tables))

  /** Like [[sql]] with per-query `options`. */
  def sql(
      statement: String,
      tables: Map[String, Dataset[Row]],
      options: QueryOptions,
  ): QueryResult =
    engine.scoped(Sql.run(statement, tables, Seq.empty, options))

  /** Like [[sql]], binding each `?` from `params`. */
  def sql(
      statement: String,
      tables: Map[String, Dataset[Row]],
      params: Seq[SqlParam],
  ): QueryResult =
    engine.scoped(Sql.run(statement, tables, params, QueryOptions()))

  /** The stable description of `statement`. Executes nothing. */
  def explain(statement: String, tables: Map[String, Dataset[Row]]): String =
    engine.scoped(Sql.explain(statement, tables))

  /** Like [[explain]], with `params` bound. The description shows the bound values. */
  def explain(
      statement: String,
      tables: Map[String, Dataset[Row]],
      params: Seq[SqlParam],
  ): String =
    engine.scoped(Sql.explain(statement, tables, params))
