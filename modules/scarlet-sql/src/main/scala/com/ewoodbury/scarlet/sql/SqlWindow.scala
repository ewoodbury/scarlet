package com.ewoodbury.scarlet.sql

import scala.jdk.CollectionConverters.*

import net.sf.jsqlparser.expression.operators.relational.ExpressionList
import net.sf.jsqlparser.expression.{AnalyticExpression, AnalyticType, Expression}
import net.sf.jsqlparser.statement.select.{AllColumns, OrderByElement}

import com.ewoodbury.scarlet.core.*

/**
 * Ranking and running-aggregate windows in a select list.
 *
 * `row_number`, `rank`, and `dense_rank` over `PARTITION BY` / `ORDER BY` append one Int64 column.
 * `rank` and `dense_rank` need an `ORDER BY`. `sum`, `count`, and `avg` use the whole partition
 * when there is no ORDER BY, otherwise RANGE unbounded preceding to the current row, with peers
 * included. A frame clause, a named window, `DISTINCT`, `FILTER`, `IGNORE NULLS`, or any other
 * function names the node.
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
    val (withArg, fn) = functionOf(analytic, frame)
    val (partitioned, partitions) = partitionOrdinals(analytic, withArg)
    val (ordered, keys) = orderKeys(analytic, partitioned)
    if (fn == WindowFn.Rank || fn == WindowFn.DenseRank) && keys.isEmpty then
      SqlConvert.unsupported(analytic)
    val call = WindowCall(fn, s"${fn.defaultName}_${ordered.next}")
    val rows = ordered.rows.windowColumns(partitions, keys, Vector(call))
    val next = ordered.copy(rows = rows, next = ordered.next + 1)
    val ordinal = WideFields
      .known(rows.plan)
      .map(_.size - 1)
      .getOrElse(throw new IllegalArgumentException("a window did not append"))
    (next, ordinal)

  private def functionOf(
      analytic: AnalyticExpression,
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, WindowFn) =
    val name = analytic.getName
    if name == null then SqlConvert.unsupported(analytic)
    else if name.equalsIgnoreCase("row_number") then
      refuseArgument(analytic)
      (frame, WindowFn.RowNumber)
    else if name.equalsIgnoreCase("rank") then
      refuseArgument(analytic)
      (frame, WindowFn.Rank)
    else if name.equalsIgnoreCase("dense_rank") then
      refuseArgument(analytic)
      (frame, WindowFn.DenseRank)
    else if name.equalsIgnoreCase("count") then countOf(analytic, frame)
    else if name.equalsIgnoreCase("sum") then aggregateOf(analytic, frame, sum = true)
    else if name.equalsIgnoreCase("avg") then aggregateOf(analytic, frame, sum = false)
    else SqlConvert.unsupported(analytic)

  private def countOf(
      analytic: AnalyticExpression,
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, WindowFn) =
    if countStar(analytic) then (frame, WindowFn.CountStar)
    else
      val (next, ordinal) = SqlExpr.side(analytic.getExpression, frame)
      (next, WindowFn.Count(ordinal))

  private def countStar(analytic: AnalyticExpression): Boolean =
    analytic.isAllColumns || analytic.getExpression == null ||
      (SqlConvert.unwrap(analytic.getExpression) match
        case _: AllColumns => true
        case _ => false)

  private def aggregateOf(
      analytic: AnalyticExpression,
      frame: SqlConvert.Frame,
      sum: Boolean,
  ): (SqlConvert.Frame, WindowFn) =
    if analytic.isAllColumns || analytic.getExpression == null then
      SqlConvert.unsupported(analytic)
    val (next, ordinal) = SqlExpr.side(analytic.getExpression, frame)
    val fn = if sum then WindowFn.Sum(ordinal) else WindowFn.Avg(ordinal)
    val _ = WindowFn.outputKind(fn, fieldsOf(next))
    (next, fn)

  private def fieldsOf(frame: SqlConvert.Frame): Vector[ColumnField] =
    WideFields
      .known(frame.rows.plan)
      .getOrElse(throw new IllegalArgumentException("the table has no wide schema"))

  private def refuseArgument(analytic: AnalyticExpression): Unit =
    if analytic.getExpression != null || analytic.isAllColumns then
      SqlConvert.unsupported(analytic)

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
