package com.ewoodbury.scarlet.sql

import com.ewoodbury.scarlet.api.{Dataset, ScarletEngine}
import com.ewoodbury.scarlet.core.{QueryOptions, Row}
import com.ewoodbury.scarlet.javaapi.sql.SqlFunctions
import com.ewoodbury.scarlet.sql.internal.SqlEngineFunctions

/**
 * SQL on the engine the caller already holds. Import `com.ewoodbury.scarlet.sql.*` (or this file's
 * extensions) and write `engine.sql(statement, tables)`. The parser stays in this module, so the
 * api jar does not depend on it.
 */
extension (engine: ScarletEngine)

  /**
   * Associates an immutable set of Java SQL functions with this engine for its SQL entry points.
   * Returns the same engine so calls can chain. The set is held weakly with the engine.
   */
  def withFunctions(functions: SqlFunctions): ScarletEngine =
    SqlEngineFunctions.attach(engine, functions)
    engine

  /** Parses `statement` once. Later runs stay on this engine and do not parse again. */
  def prepare(statement: String): PreparedQuery =
    PreparedQuery.prepare(engine, statement, SqlEngineFunctions.of(engine))

  /** Runs `statement` over `tables` under this engine's conf and runtime. */
  def sql(statement: String, tables: Map[String, Dataset[Row]]): QueryResult =
    engine.scoped(
      Sql.runWithFunctions(
        statement,
        tables,
        SqlEngineFunctions.of(engine),
        Some(engine.sqlCatalog),
      ),
    )

  /** Like [[sql]] with per-query `options`. */
  def sql(
      statement: String,
      tables: Map[String, Dataset[Row]],
      options: QueryOptions,
  ): QueryResult =
    engine.scoped(
      Sql.runWithFunctions(
        statement,
        tables,
        SqlEngineFunctions.of(engine),
        Seq.empty,
        options,
        Some(engine.sqlCatalog),
      ),
    )

  /** Like [[sql]], binding each `?` from `params`. */
  def sql(
      statement: String,
      tables: Map[String, Dataset[Row]],
      params: Seq[SqlParam],
  ): QueryResult =
    engine.scoped(
      Sql.runWithFunctions(
        statement,
        tables,
        SqlEngineFunctions.of(engine),
        params,
        QueryOptions(),
        Some(engine.sqlCatalog),
      ),
    )

  /** The stable description of `statement`. Executes nothing. */
  def explain(statement: String, tables: Map[String, Dataset[Row]]): String =
    engine.scoped(
      Sql.explainWithFunctions(
        statement,
        tables,
        SqlEngineFunctions.of(engine),
        Seq.empty,
        Some(engine.sqlCatalog),
      ),
    )

  /** Like [[explain]], with `params` bound. The description shows the bound values. */
  def explain(
      statement: String,
      tables: Map[String, Dataset[Row]],
      params: Seq[SqlParam],
  ): String =
    engine.scoped(
      Sql.explainWithFunctions(
        statement,
        tables,
        SqlEngineFunctions.of(engine),
        params,
        Some(engine.sqlCatalog),
      ),
    )
