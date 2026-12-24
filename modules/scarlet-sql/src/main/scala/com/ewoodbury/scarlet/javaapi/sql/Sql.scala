package com.ewoodbury.scarlet.javaapi.sql

import com.ewoodbury.scarlet.javaapi.internal.QueryOptionsHandles
import com.ewoodbury.scarlet.javaapi.sql.internal.SqlAccess
import com.ewoodbury.scarlet.javaapi.{QueryOptions, Table}
import com.ewoodbury.scarlet.sql.Sql as ScalaSql

/**
 * The SQL entry for Java hosts: one SELECT over named tables, with Java types at the boundary.
 * Tables are [[com.ewoodbury.scarlet.javaapi.Table]] values keyed by the name the statement
 * references; the result is a [[QueryResult]] — rows for a row projection, a `Long` for a scalar
 * aggregate. Per-query bounds come from [[com.ewoodbury.scarlet.javaapi.QueryOptions]]; an engine
 * overload runs the statement and any row actions on the returned [[QueryResult]] under the
 * engine's conf and runtime without touching the process globals.
 *
 * A statement outside the closed set throws, and the message names the SQL construct. See
 * `docs/SQL-REFERENCE.md` for the supported grammar.
 */
object Sql:

  /** Runs `sql` over `tables` through the process facade and returns the result. */
  def run(sql: String, tables: java.util.Map[String, Table]): QueryResult =
    new QueryResult(ScalaSql.run(sql, SqlAccess.tables(tables)), None)

  /** Like [[run]], with per-query `options` applied to the bind and the returned rows' actions. */
  def run(
      sql: String,
      tables: java.util.Map[String, Table],
      params: java.util.List[?],
      options: QueryOptions,
  ): QueryResult =
    new QueryResult(
      ScalaSql.run(
        sql,
        SqlAccess.tables(tables),
        SqlAccess.params(params),
        QueryOptionsHandles.options(options),
      ),
      None,
    )

  /** The stable description of `sql` planned through the process facade. Executes nothing. */
  def explain(sql: String, tables: java.util.Map[String, Table]): String =
    ScalaSql.explain(sql, SqlAccess.tables(tables))

  /** Like [[explain]], with `params` bound. The description shows the bound values. */
  def explain(
      sql: String,
      tables: java.util.Map[String, Table],
      params: java.util.List[?],
  ): String =
    ScalaSql.explain(sql, SqlAccess.tables(tables), SqlAccess.params(params))
