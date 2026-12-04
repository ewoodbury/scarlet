package com.ewoodbury.scarlet.sql

import scala.jdk.CollectionConverters.*

import net.sf.jsqlparser.expression.operators.relational.ExpressionList
import net.sf.jsqlparser.expression.{AnalyticExpression, AnalyticType, Expression}
import net.sf.jsqlparser.statement.select.OrderByElement

import com.ewoodbury.scarlet.core.*

/**
 * Ranking windows in a select list.
 *
 * `row_number`, `rank`, and `dense_rank` over `PARTITION BY` / `ORDER BY` append one Int64 column.
 * `rank` and `dense_rank` need an `ORDER BY`. A frame clause, a named window, `DISTINCT`,
 * `FILTER`, `IGNORE NULLS`, or any other function names the node.
 */
private[sql] object SqlWindow:

  def orSide(
      expr: Expression,
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, Int) =
    SqlConvert.unwrap(expr) match
      case analytic: AnalyticExpression => bind(analytic, frame)
      case _ => SqlExpr.side(expr, frame)

  def bind(
      analytic: AnalyticExpression,
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, Int) =
    refuseExtras(analytic)
    val fn = functionOf(analytic)
    val (partitioned, partitions) = partitionOrdinals(analytic, frame)
    val (ordered, keys) = orderKeys(analytic, partitioned)
    if (fn == WindowFn.Rank || fn == WindowFn.DenseRank) && keys.isEmpty then
      SqlConvert.unsupported(analytic)
    val call = WindowCall(fn, fn.defaultName)
    val rows = ordered.rows.windowColumns(partitions, keys, Vector(call))
    val next = ordered.copy(rows = rows)
    val ordinal = WideFields
      .known(rows.plan)
      .map(_.size - 1)
      .getOrElse(throw new IllegalArgumentException("a window did not append"))
    (next, ordinal)

  private def functionOf(analytic: AnalyticExpression): WindowFn =
    val name = analytic.getName
    if name == null then SqlConvert.unsupported(analytic)
    else if name.equalsIgnoreCase("row_number") then WindowFn.RowNumber
    else if name.equalsIgnoreCase("rank") then WindowFn.Rank
    else if name.equalsIgnoreCase("dense_rank") then WindowFn.DenseRank
    else SqlConvert.unsupported(analytic)

  private def refuseExtras(analytic: AnalyticExpression): Unit =
    if analytic.getType != AnalyticType.OVER then SqlConvert.unsupported(analytic)
    if analytic.getWindowElement != null then SqlConvert.unsupported(analytic)
    if analytic.getWindowName != null then SqlConvert.unsupported(analytic)
    if analytic.isDistinct || analytic.isUnique then SqlConvert.unsupported(analytic)
    if analytic.isIgnoreNulls || analytic.isIgnoreNullsOutside then
      SqlConvert.unsupported(analytic)
    if analytic.getFilterExpression != null then SqlConvert.unsupported(analytic)
    if analytic.getKeep != null then SqlConvert.unsupported(analytic)
    if analytic.getHavingClause != null then SqlConvert.unsupported(analytic)
    if analytic.getLimit != null then SqlConvert.unsupported(analytic)
    if analytic.getOffset != null || analytic.getDefaultValue != null then
      SqlConvert.unsupported(analytic)
    if analytic.getExpression != null || analytic.isAllColumns then
      SqlConvert.unsupported(analytic)

  private def partitionOrdinals(
      analytic: AnalyticExpression,
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, Vector[Int]) =
    val list = partitionsOf(analytic)
    if list == null then (frame, Vector.empty)
    else
      list.getExpressions.asScala.toVector.foldLeft((frame, Vector.empty[Int])) {
        case ((current, ordinals), expr) =>
          val (next, ordinal) = SqlExpr.side(expr, current)
          (next, ordinals :+ ordinal)
      }

  private def orderKeys(
      analytic: AnalyticExpression,
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, Vector[SortKey]) =
    val elements = ordersOf(analytic)
    if elements == null then (frame, Vector.empty)
    else
      elements.asScala.toVector.foldLeft((frame, Vector.empty[SortKey])) {
        case ((current, keys), element) =>
          if element.getNullOrdering != null || element.isMysqlWithRollup then
            SqlConvert.unsupported(element)
          val expr = element.getExpression
          if expr == null then SqlConvert.unsupported(element)
          val (next, ordinal) = SqlExpr.side(expr, current)
          (next, keys :+ SortKey(ordinal, descending = !element.isAsc))
      }

  private def partitionsOf(analytic: AnalyticExpression): ExpressionList[?] =
    val direct = analytic.getPartitionExpressionList
    if direct != null then direct
    else
      val definition = analytic.getWindowDefinition
      if definition == null then null
      else definition.getPartitionExpressionList

  private def ordersOf(analytic: AnalyticExpression): java.util.List[OrderByElement] =
    val direct = analytic.getOrderByElements
    if direct != null then direct
    else
      val definition = analytic.getWindowDefinition
      if definition == null then null
      else definition.getOrderByElements
