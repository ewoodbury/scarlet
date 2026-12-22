package com.ewoodbury.scarlet.sql

import java.util.Locale
import java.util.concurrent.atomic.AtomicReference

import scala.annotation.targetName

import net.sf.jsqlparser.statement.Statement

import com.ewoodbury.scarlet.api.{Dataset, RetainedQueryOptions, ScarletEngine}
import com.ewoodbury.scarlet.core.*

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

  /** Last converted result, keyed by table identity, parameters, and engine configuration. */
  private val cache =
    new AtomicReference[Option[(PreparedQuery.CacheKey, QueryResult)]](None)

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
          case None => recall(tables, params)
          case Some(opts) =>
            val result = QueryOptions.using(opts)(converted(tables))
            result match
              case QueryResult.Rows(rows) =>
                RetainedQueryOptions.attach(rows.plan, opts)
                result
              case scalar => scalar
      }
    }

  private def converted(tables: Map[String, Dataset[Row]]): QueryResult =
    SqlBind(SqlConvert.runParsed(parsed, tables))

  /**
   * The cached result when the key is still the default configuration. The check runs again after
   * conversion, so a call that changes the current options does not store.
   */
  private def recall(
      tables: Map[String, Dataset[Row]],
      params: Seq[SqlParam],
  ): QueryResult =
    def reusable =
      if QueryOptions.current == QueryOptions.default then PreparedQuery.cacheKey(tables, params)
      else None
    reusable.flatMap { found =>
      cache.get().collect { case (stored, result) if stored.matches(found) => result }
    } match
      case Some(result) => result
      case None =>
        val result = converted(tables)
        reusable.foreach(found => cache.set(Some((found, result))))
        result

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

  private final class CacheKey(
      val tables: Vector[(String, Dataset[Row])],
      val params: Vector[SqlParam],
      val config: EngineConfig,
  ):
    def matches(other: CacheKey): Boolean =
      config == other.config && params == other.params && tables.length == other.tables.length &&
        tables.zip(other.tables).forall { case ((name, rows), (otherName, otherRows)) =>
          name == otherName && (rows eq otherRows)
        }

  private def cacheKey(
      tables: Map[String, Dataset[Row]],
      params: Seq[SqlParam],
  ): Option[CacheKey] =
    val normalized = tables.toVector
      .map((name, rows) => (name.toLowerCase(Locale.ROOT), rows))
      .sortBy(_._1)
    Option.when(normalized.forall((_, rows) => materialized(rows.plan)))(
      new CacheKey(normalized, params.toVector, EngineConfig.get),
    )

  /** True when the table plan has no lazy table scan, so a cached scalar result stays valid. */
  private def materialized(plan: Plan[?]): Boolean = plan match
    case _: Plan.TableScan => false
    case Plan.Source(_, _) => true
    case Plan.RelOp(_, sources) => sources.forall(materialized)
    case Plan.MapPartitionsOp(source, _) => materialized(source)
    case Plan.RepartitionOp(source, _) => materialized(source)
    case Plan.CoalesceOp(source, _) => materialized(source)
    case Plan.PartitionByOp(source, _) => materialized(source)
    case Plan.MapOp(source, _) => materialized(source)
    case Plan.FilterOp(source, _) => materialized(source)
    case Plan.FlatMapOp(source, _) => materialized(source)
    case Plan.FlatMapValuesOp(source, _) => materialized(source)
    case Plan.SortByOp(source, _, _) => materialized(source)
    case Plan.CoGroupOp(left, right) => materialized(left) && materialized(right)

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
