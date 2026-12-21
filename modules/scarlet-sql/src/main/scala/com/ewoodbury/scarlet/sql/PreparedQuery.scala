package com.ewoodbury.scarlet.sql

import scala.annotation.targetName

import net.sf.jsqlparser.statement.Statement

import com.ewoodbury.scarlet.api.{Dataset, RetainedQueryOptions, ScarletEngine}
import com.ewoodbury.scarlet.core.{QueryOptions, Row, ScarletFailure, TableSource}

/**
 * One SQL statement, parsed once.
 *
 * [[run]] and [[explain]] bind tables and parameters without calling the parser again. The value
 * is immutable. Concurrent calls are safe. An empty statement, a syntax error, and mixed `?` /
 * `?n` placeholders fail at [[PreparedQuery.prepare]] with
 * [[com.ewoodbury.scarlet.core.ScarletUserFailure]].
 */
final class PreparedQuery private (
    private val parsed: Statement,
    private val slots: Vector[(Int, Boolean)],
    private val engine: Option[ScarletEngine],
):

  /** Runs this statement over `tables`. */
  def run(tables: Map[String, Dataset[Row]]): QueryResult =
    execute(tables, Seq.empty, None)

  /** Like [[run]], binding each `?` from `params`. */
  def run(tables: Map[String, Dataset[Row]], params: Seq[SqlParam]): QueryResult =
    execute(tables, params, None)

  /** Like [[run]], under per-query `options`. */
  def run(tables: Map[String, Dataset[Row]], options: QueryOptions): QueryResult =
    execute(tables, Seq.empty, Some(options))

  /** Like [[run]] with `params` and per-query `options`. */
  def run(
      tables: Map[String, Dataset[Row]],
      params: Seq[SqlParam],
      options: QueryOptions,
  ): QueryResult =
    execute(tables, params, Some(options))

  /** Like [[run]], with every table a lazy [[com.ewoodbury.scarlet.core.TableSource]]. */
  @targetName("runSources")
  def run(tables: Map[String, TableSource]): QueryResult =
    run(rowsOf(tables))

  /**
   * Like [[run]] with `params`, with every table a lazy
   * [[com.ewoodbury.scarlet.core.TableSource]].
   */
  @targetName("runSourcesWithParams")
  def run(tables: Map[String, TableSource], params: Seq[SqlParam]): QueryResult =
    run(rowsOf(tables), params)

  /**
   * Like [[run]] with `options`, with every table a lazy
   * [[com.ewoodbury.scarlet.core.TableSource]].
   */
  @targetName("runSourcesWithOptions")
  def run(tables: Map[String, TableSource], options: QueryOptions): QueryResult =
    run(rowsOf(tables), options)

  /**
   * Like [[run]] with `params` and `options`, with every table a lazy
   * [[com.ewoodbury.scarlet.core.TableSource]].
   */
  @targetName("runSourcesWithParamsAndOptions")
  def run(
      tables: Map[String, TableSource],
      params: Seq[SqlParam],
      options: QueryOptions,
  ): QueryResult =
    run(rowsOf(tables), params, options)

  /** The stable description of this statement. Executes nothing. */
  def explain(tables: Map[String, Dataset[Row]]): String =
    described(tables, Seq.empty)

  /** Like [[explain]], with `params` bound. The description shows the bound values. */
  def explain(tables: Map[String, Dataset[Row]], params: Seq[SqlParam]): String =
    described(tables, params)

  /** Like [[explain]], with every table a lazy [[com.ewoodbury.scarlet.core.TableSource]]. */
  @targetName("explainSources")
  def explain(tables: Map[String, TableSource]): String =
    explain(rowsOf(tables))

  /**
   * Like [[explain]] with `params`, with every table a lazy
   * [[com.ewoodbury.scarlet.core.TableSource]].
   */
  @targetName("explainSourcesWithParams")
  def explain(tables: Map[String, TableSource], params: Seq[SqlParam]): String =
    explain(rowsOf(tables), params)

  private def rowsOf(tables: Map[String, TableSource]): Map[String, Dataset[Row]] =
    tables.map((name, source) => name -> Dataset.fromSource(source))

  private def execute(
      tables: Map[String, Dataset[Row]],
      params: Seq[SqlParam],
      options: Option[QueryOptions],
  ): QueryResult =
    scoped {
      SqlParams.bind(slots, params) {
        options match
          case None => SqlBind(SqlConvert.runParsed(parsed, tables))
          case Some(opts) =>
            val result = QueryOptions.using(opts)(SqlBind(SqlConvert.runParsed(parsed, tables)))
            result match
              case QueryResult.Rows(rows) =>
                RetainedQueryOptions.attach(rows.plan, opts)
                result
              case scalar => scalar
      }
    }

  private def described(tables: Map[String, Dataset[Row]], params: Seq[SqlParam]): String =
    scoped {
      SqlParams.bind(slots, params) {
        SqlConvert.explainParsed(parsed, tables).explain()
      }
    }

  private def scoped[A](body: => A): A = engine match
    case None => body
    case Some(owned) => owned.scoped(body)

object PreparedQuery:

  /** Parses `statement` once. An empty statement or a syntax error is a user failure. */
  def prepare(statement: String): PreparedQuery =
    build(statement, None)

  private[scarlet] def prepare(engine: ScarletEngine, statement: String): PreparedQuery =
    build(statement, Some(engine))

  private def build(statement: String, engine: Option[ScarletEngine]): PreparedQuery =
    if statement.isEmpty then
      throw ScarletFailure.user("requirement failed: sql must not be empty")
    val parsed = SqlSubstring.parse(statement)
    val slots = SqlParams.placeholders(parsed)
    SqlParams.shape(slots)
    new PreparedQuery(parsed, slots, engine)
