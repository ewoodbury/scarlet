package com.ewoodbury.scarlet.sql

import java.lang.invoke.{MethodHandle, MethodHandles, MethodType}
import java.util.Locale
import java.util.concurrent.atomic.AtomicReference

import net.sf.jsqlparser.statement.Statement

import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.api.internal.{EngineCatalog, RetainedQueryOptions}
import com.ewoodbury.scarlet.api.{Dataset, ScarletEngine}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, Plan, ScarletFailure}
import com.ewoodbury.scarlet.javaapi.sql.SqlFunctions
import com.ewoodbury.scarlet.sql.internal.*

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
    private val functions: Option[SqlFunctions],
):

  /** Last converted result, keyed by table identity, parameters, and engine configuration. */
  private val cache =
    new AtomicReference[Option[(CacheKey, EngineConfig, QueryResult)]](None)

  /** Plans of earlier runs, without any result: a table over a file may change between runs. */
  private val plans = new SqlPlans

  /** How many plans this statement keeps. */
  private[scarlet] def keptPlans: Int = plans.size

  /** Runs this statement over `tables`. */
  def run(tables: Map[String, Dataset[Row]]): QueryResult =
    execute(tables, Seq.empty, None)

  /** Like [[run]] with `params` and per-query `options`. */
  def run(
      tables: Map[String, Dataset[Row]],
      params: Seq[SqlParam],
      options: QueryOptions,
  ): QueryResult =
    execute(tables, params, Some(options))

  /** The stable description of this statement. Executes nothing. */
  def explain(tables: Map[String, Dataset[Row]]): String =
    described(tables, Seq.empty)

  /** Like [[explain]], with `params` bound. The description shows the bound values. */
  def explain(tables: Map[String, Dataset[Row]], params: Seq[SqlParam]): String =
    described(tables, params)

  private def execute(
      tables: Map[String, Dataset[Row]],
      params: Seq[SqlParam],
      options: Option[QueryOptions],
  ): QueryResult =
    scoped {
      SqlParams.bind(slots, params) {
        options match
          case None => if writing then converted(tables, params) else recall(tables, params)
          case Some(opts) =>
            val result = QueryOptions.using(opts)(converted(tables, params))
            result match
              case QueryResult.Rows(rows) =>
                RetainedQueryOptions.attach(rows.plan, opts)
                result
              case scalar => scalar
      }
    }

  private def converted(tables: Map[String, Dataset[Row]], params: Seq[SqlParam]): QueryResult =
    val activeCatalog = catalog
    val convert = () =>
      functions match
        case Some(active) =>
          SqlBind(SqlConvert.runParsedWithFunctions(parsed, tables, active, activeCatalog))
        case None => SqlBind(SqlConvert.runParsed(parsed, tables))
    if activeCatalog.nonEmpty || writing then convert()
    else
      plans.rows(tables, params.toVector, fixed) {
        convert()
      }

  /** The session catalog of this statement's engine, when it has one. */
  private def catalog: Option[EngineCatalog] = engine.map(_.sqlCatalog)

  /** A write statement executes every time and is never cached or planned. */
  private val writing: Boolean = SqlCatalog.isWrite(parsed)

  /** Whether the statement means the same at any time. */
  private lazy val fixed: Boolean =
    !writing &&
      !functions.exists(active => !active.allDeterministic) &&
      !SqlShared.volatile(parsed.synchronized(SqlMentions.of(parsed).rendering))

  /**
   * The cached result when the key is still the default configuration. The check runs again after
   * conversion, so a call that changes the current options does not store.
   */
  private final class CacheKey(
      private val tables: Vector[(String, Dataset[Row])],
      private val params: Vector[SqlParam],
      private val catalogVersion: Option[Long],
  ):
    def matches(other: CacheKey): Boolean =
      catalogVersion == other.catalogVersion && SqlPlans.sameParams(params, other.params) &&
        tables.length == other.tables.length &&
        tables.zip(other.tables).forall { case ((name, rows), (otherName, otherRows)) =>
          name == otherName && (rows eq otherRows)
        }

  private def cacheKey(
      tables: Map[String, Dataset[Row]],
      params: Seq[SqlParam],
  ): Option[(CacheKey, EngineConfig)] =
    if writing || functions.exists(active => !active.allDeterministic) then None
    else
      val normalized = tables.toVector
        .map((name, rows) => (name.toLowerCase(Locale.ROOT), rows))
        .sortBy(_._1)
      val version = catalog.map(_.currentVersion)
      Option.when(normalized.forall((_, rows) => materialized(rows.plan)))(
        (new CacheKey(normalized, params.toVector, version), EngineConfig.get),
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

  private def recall(
      tables: Map[String, Dataset[Row]],
      params: Seq[SqlParam],
  ): QueryResult =
    def reusable =
      if QueryOptions.current == QueryOptions.default then cacheKey(tables, params)
      else None
    val hit = reusable.flatMap { (found, config) =>
      cache.get() match
        case Some((stored, storedConfig, result))
            if storedConfig == config && stored.matches(found) =>
          Some(result)
        case _ => None
    }
    hit match
      case Some(result) => result
      case None =>
        val result = converted(tables, params)
        reusable.foreach((found, config) => cache.set(Some((found, config, result))))
        result

  private def described(tables: Map[String, Dataset[Row]], params: Seq[SqlParam]): String =
    scoped {
      SqlParams.bind(slots, params) {
        SqlCatalog.withCatalog(catalog, tables) {
          val rows = functions match
            case Some(active) => SqlConvert.explainParsedWithFunctions(parsed, tables, active)
            case None => SqlConvert.explainParsed(parsed, tables)
          rows.explain()
        }
      }
    }

  private def scoped[A](body: => A): A = engine match
    case None => body
    case Some(owned) => owned.scoped(body)

object PreparedQuery:

  /** Parses `statement` once. An empty statement or a syntax error is a user failure. */
  def prepare(statement: String): PreparedQuery =
    build(statement, None, None)

  private[scarlet] def prepare(engine: ScarletEngine, statement: String): PreparedQuery =
    build(statement, Some(engine), None)

  private[scarlet] def prepare(
      engine: ScarletEngine,
      statement: String,
      functions: SqlFunctions,
  ): PreparedQuery =
    build(statement, Some(engine), Some(functions))

  private val ctor: MethodHandle =
    MethodHandles
      .privateLookupIn(classOf[PreparedQuery], MethodHandles.lookup())
      .findConstructor(
        classOf[PreparedQuery],
        MethodType.methodType(
          java.lang.Void.TYPE,
          classOf[Statement],
          classOf[Vector[?]],
          classOf[Option[?]],
          classOf[Option[?]],
        ),
      )

  private def construct(
      parsed: Statement,
      slots: Vector[(Int, Boolean)],
      engine: Option[ScarletEngine],
      functions: Option[SqlFunctions],
  ): PreparedQuery =
    ctor.invoke(parsed, slots, engine, functions) match
      case found: PreparedQuery => found
      case _ => throw new IllegalStateException("PreparedQuery constructor returned another type")

  private def build(
      statement: String,
      engine: Option[ScarletEngine],
      functions: Option[SqlFunctions],
  ): PreparedQuery =
    if statement.isEmpty then
      throw ScarletFailure.user("requirement failed: sql must not be empty")
    val parsed = SqlSubstring.parse(statement)
    val slots = SqlParams.placeholders(parsed)
    SqlParams.shape(slots)
    construct(parsed, slots, engine, functions)
