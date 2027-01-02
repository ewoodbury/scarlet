package com.ewoodbury.scarlet.sql.internal

import scala.jdk.CollectionConverters.*

import net.sf.jsqlparser.statement.ExplainStatement

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.core.internal.{ScarletFailure, WideInput}
import com.ewoodbury.scarlet.javaapi.sql.SqlFunctions
import com.ewoodbury.scarlet.sql.QueryResult

/**
 * `EXPLAIN <query>` as a row statement: one text row per line of the plan `Sql.explain` describes,
 * under the column `plan`. It executes nothing. Options such as `ANALYZE` and `VERBOSE` are
 * refused by name; `EXPLAIN ANALYZE` is designed separately.
 */
private[sql] object SqlExplainStatement:

  def rows(
      explain: ExplainStatement,
      tables: Map[String, Dataset[Row]],
      functions: Option[SqlFunctions],
  ): QueryResult =
    val options: Vector[ExplainStatement.OptionType] =
      Option(explain.getOptions)
        .fold(Vector.empty[ExplainStatement.OptionType])(_.keySet().asScala.toVector)
    if options.nonEmpty then
      val named = options.map(_.name()).mkString(" ")
      throw ScarletFailure.unsupported(s"EXPLAIN $named is not supported")
    if explain.getTable != null || explain.getStatement == null then
      throw ScarletFailure.unsupported("EXPLAIN needs a query")
    val described = functions match
      case Some(active) =>
        SqlConvert.explainParsedWithFunctions(explain.getStatement, tables, active)
      case None => SqlConvert.explainParsed(explain.getStatement, tables)
    val lines = described.explain().split("\n", -1)
    QueryResult.Rows(DatasetPlans.ofColumns(Vector(WideInput.strings("plan", lines)), 1))
