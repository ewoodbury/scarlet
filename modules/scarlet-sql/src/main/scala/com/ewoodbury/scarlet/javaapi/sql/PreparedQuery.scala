package com.ewoodbury.scarlet.javaapi.sql

import com.ewoodbury.scarlet.api.ScarletEngine
import com.ewoodbury.scarlet.javaapi.{QueryOptions, Table}
import com.ewoodbury.scarlet.sql.{PreparedQuery as ScalaPrepared, QueryResult as ScalaResult}

/**
 * One SQL statement, parsed once, for Java hosts.
 *
 * [[run]] and [[explain]] bind tables and parameters without calling the parser again. The value
 * is immutable. Concurrent calls are safe. Row actions on a result use the engine that prepared
 * the statement.
 */
final class PreparedQuery private[javaapi] (
    private val prepared: ScalaPrepared,
    private val engine: Option[ScarletEngine],
):

  /** Runs this statement over `tables`. */
  def run(tables: java.util.Map[String, Table]): QueryResult =
    result(prepared.run(Sql.scalaTables(tables)))

  /** Like [[run]], binding each `?` from `params`. */
  def run(tables: java.util.Map[String, Table], params: java.util.List[?]): QueryResult =
    result(prepared.run(Sql.scalaTables(tables), Sql.scalaParams(params)))

  /** Like [[run]], under per-query `options`. */
  def run(tables: java.util.Map[String, Table], options: QueryOptions): QueryResult =
    result(prepared.run(Sql.scalaTables(tables), QueryOptions.Access.options(options)))

  /** Like [[run]] with `params` and per-query `options`. */
  def run(
      tables: java.util.Map[String, Table],
      params: java.util.List[?],
      options: QueryOptions,
  ): QueryResult =
    result(
      prepared.run(
        Sql.scalaTables(tables),
        Sql.scalaParams(params),
        QueryOptions.Access.options(options),
      ),
    )

  /** The stable description of this statement. Executes nothing. */
  def explain(tables: java.util.Map[String, Table]): String =
    prepared.explain(Sql.scalaTables(tables))

  /** Like [[explain]], with `params` bound. The description shows the bound values. */
  def explain(tables: java.util.Map[String, Table], params: java.util.List[?]): String =
    prepared.explain(Sql.scalaTables(tables), Sql.scalaParams(params))

  private def result(value: ScalaResult): QueryResult =
    new QueryResult(value, engine)
