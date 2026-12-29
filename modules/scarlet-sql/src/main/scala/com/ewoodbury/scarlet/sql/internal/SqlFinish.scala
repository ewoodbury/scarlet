package com.ewoodbury.scarlet.sql.internal

import java.util.Locale

import scala.jdk.CollectionConverters.*

import net.sf.jsqlparser.expression.*
import net.sf.jsqlparser.schema.Column
import net.sf.jsqlparser.statement.select.{Fetch, Limit, Offset, OrderByElement, PlainSelect}

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{Rel, ScarletFailure, SortKey, WideFields, WideRel}
import com.ewoodbury.scarlet.sql.{QueryResult, SqlParam}

/**
 * Order, then project, then limit. FETCH FIRST / NEXT n ROW[S] ONLY is a limit; WITH TIES and a
 * FETCH together with LIMIT are refused. Sort still sees columns the select list drops. An ORDER
 * BY expression that is not a column, an alias, or a listed aggregate is computed on the input,
 * then dropped by the later project. A bare integer literal is a 1-based select-list position.
 * SELECT DISTINCT projects first, keeps the first copy of each projected row, then orders those
 * columns, then projects away any computed sort key, then limits. DISTINCT ON names the node. A
 * second key may descend, and a tie keeps input order. Three or more keys use the wide sort list,
 * which lowers onto Executor. A float or a decimal key uses that list too. A scalar names the node
 * that asked for a tail, including DISTINCT.
 */
private[sql] object SqlFinish:

  def finish(plain: PlainSelect, prepared: SqlConvert.Prepared): QueryResult =
    if plain.getQualify() != null then SqlConvert.unsupported(plain.getQualify())
    prepared match
      case SqlConvert.Prepared.Value(result) =>
        if plain.getDistinct != null then SqlConvert.unsupported(plain.getDistinct)
        refuseTail(plain)
        result
      case SqlConvert.Prepared.Rows(rows, spec) =>
        if isSelectDistinct(plain) then
          val projected = project(rows, spec)
          val unique = projected.distinct()
          val kept = outputSpec(unique, plain.getDistinct)
          val ordered = order(plain, unique, kept, distinct = true)
          QueryResult.Rows(limit(plain, project(ordered, kept)))
        else
          val ordered = order(plain, rows, spec, distinct = false)
          QueryResult.Rows(limit(plain, project(ordered, spec)))

  private def refuseTail(plain: PlainSelect): Unit =
    val elements = plain.getOrderByElements
    if elements != null && !elements.isEmpty then SqlConvert.unsupported(elements.get(0))
    if plain.getLimit != null then SqlConvert.unsupported(plain.getLimit)
    if plain.getOffset != null then SqlConvert.unsupported(plain.getOffset)
    if plain.getFetch != null then SqlConvert.unsupported(plain.getFetch)

  private def isSelectDistinct(plain: PlainSelect): Boolean =
    val node = plain.getDistinct
    if node == null then false
    else
      val on = node.getOnSelectItems
      if on != null && !on.isEmpty then SqlConvert.unsupported(node)
      else true

  private def outputSpec(
      rows: Dataset[Row],
      node: AnyRef,
  ): Vector[(Int, String)] =
    SqlConvert.identitySpec(fieldsOf(rows, node))

  private def order(
      plain: PlainSelect,
      rows: Dataset[Row],
      spec: Vector[(Int, String)],
      distinct: Boolean,
  ): Dataset[Row] =
    val elements = plain.getOrderByElements
    if elements == null || elements.isEmpty then rows
    else
      val (ready, keys) = SqlOrder.sortKeys(elements.asScala.toVector, rows) {
        (element, current) =>
          sortKey(plain, element, current, spec, distinct)
      }
      applySort(ready, keys)

  private def sortKey(
      plain: PlainSelect,
      element: OrderByElement,
      rows: Dataset[Row],
      spec: Vector[(Int, String)],
      distinct: Boolean,
  ): (Dataset[Row], (Int, Boolean)) =
    SqlOrder.refuseTail(element)
    val (next, ordinal) = sortOrdinal(plain, element, rows, spec, distinct)
    val fields = fieldsOf(next, element)
    fields.lift(ordinal).map(_.kind) match
      case Some(kind) if sortable(kind) => (next, (ordinal, !element.isAsc))
      case Some(kind) => throw ScarletFailure.unsupported(s"sort by $kind is not supported")
      case None => SqlConvert.unsupported(element)

  private def sortOrdinal(
      plain: PlainSelect,
      element: OrderByElement,
      rows: Dataset[Row],
      spec: Vector[(Int, String)],
      distinct: Boolean,
  ): (Dataset[Row], Int) =
    val expr = element.getExpression
    if expr == null then SqlConvert.unsupported(element)
    val fields = fieldsOf(rows, element)
    SqlConvert.unwrap(expr) match
      case column: Column =>
        val ordinal = aliasOrdinal(column, spec)
          .orElse(columnOrdinal(column, fields))
          .getOrElse(SqlConvert.unsupported(element))
        (rows, ordinal)
      case function: Function =>
        functionOrdinal(plain, element, function, rows, spec, distinct)
      case value: LongValue =>
        val index = SqlOrder.positionOrdinal(value, spec.size, element)
        spec.lift(index).map(pair => (rows, pair._1)).getOrElse(SqlConvert.unsupported(element))
      case _ if distinct =>
        computedOrdinal(element, expr, rows)
      case _ =>
        val (bound, ordinal) =
          SqlExpr.side(expr, SqlConvert.frameOf(rows, fieldsOf(rows, element)))
        (bound.rows, ordinal)

  /**
   * A function key over the DISTINCT projection: an aggregate or a listed select item, else a
   * function computed on the projected rows. Anything that reads an unselected column is refused
   * with ORDER BY named, not computed on the input.
   */
  private def functionOrdinal(
      plain: PlainSelect,
      element: OrderByElement,
      function: Function,
      rows: Dataset[Row],
      spec: Vector[(Int, String)],
      distinct: Boolean,
  ): (Dataset[Row], Int) =
    aggregateName(function) match
      case Some(name) =>
        val ordinal = SqlOrder
          .namedOrdinal(fieldsOf(rows, element), name)
          .getOrElse(SqlConvert.unsupported(element))
        (rows, ordinal)
      case None =>
        SqlConvert.selectOrdinal(function, SqlConvert.itemsOf(plain), spec) match
          case Some(ordinal) => (rows, ordinal)
          case None if distinct => computedOrdinal(element, function, rows)
          case None => SqlConvert.unsupported(element)

  private def computedOrdinal(
      element: OrderByElement,
      expr: Expression,
      rows: Dataset[Row],
  ): (Dataset[Row], Int) =
    try
      val (bound, ordinal) = SqlExpr.side(expr, SqlConvert.frameOf(rows, fieldsOf(rows, element)))
      (bound.rows, ordinal)
    catch case _: IllegalArgumentException => SqlConvert.unsupported(element)

  private def sortable(kind: ColumnKind): Boolean = SqlConvert.sortableKind(kind)

  private def aliasOrdinal(column: Column, spec: Vector[(Int, String)]): Option[Int] =
    val name = column.getColumnName
    if name == null then None
    else spec.collectFirst { case (ordinal, alias) if alias.equalsIgnoreCase(name) => ordinal }

  private def columnOrdinal(column: Column, fields: Vector[ColumnField]): Option[Int] =
    Option(column.getColumnName).flatMap(name => SqlOrder.namedOrdinal(fields, name))

  private def aggregateName(function: Function): Option[String] =
    val name = function.getName
    if name == null || (function.isUnique && !function.isDistinct) then None
    else if function.isDistinct then
      if name.equalsIgnoreCase("count") && !SqlConvert.countStar(function) &&
        SqlConvert.arguments(function).size == 1
      then Some("distinct")
      else None
    else if name.equalsIgnoreCase("count") && SqlConvert.countStar(function) then Some("count")
    else if SqlConvert.arguments(function).size != 1 then None
    else if name.equalsIgnoreCase("sum") then Some("sum")
    else if name.equalsIgnoreCase("min") then Some("min")
    else if name.equalsIgnoreCase("max") then Some("max")
    else if name.equalsIgnoreCase("avg") then Some("avg")
    else None

  private def applySort(
      rows: Dataset[Row],
      keys: Vector[(Int, Boolean)],
  ): Dataset[Row] =
    val fields = fieldsOf(rows, keys)
    val wideKey = keys.exists { (ordinal, _) =>
      fields.lift(ordinal).exists { field =>
        field.kind match
          case ColumnKind.Float64 | ColumnKind.Decimal(_, _) => true
          case _ => false
      }
    }
    if keys.size > 2 || wideKey then
      DatasetPlans(WideRel.map(rows.plan)(rel => Rel.Sort(rel, SortKey.fromPairs(keys))))
    else
      keys match
        case Vector((ordinal, descending)) => SqlRel.sort(rows, ordinal, descending)
        case Vector((ordinal, descending), (second, false)) =>
          SqlRel.sort(rows, ordinal, descending, Some(second))
        case Vector(_, (_, true)) =>
          DatasetPlans(WideRel.map(rows.plan)(rel => Rel.Sort(rel, SortKey.fromPairs(keys))))
        case _ => throw ScarletFailure.user("sort needs a key")

  private def project(
      rows: Dataset[Row],
      spec: Vector[(Int, String)],
  ): Dataset[Row] =
    if spec.isEmpty then rows
    else
      val fields = fieldsOf(rows, spec)
      val identity =
        spec.size == fields.size && spec.zip(fields).zipWithIndex.forall {
          case (((ordinal, name), field), index) =>
            ordinal == index && field.name == name
        }
      if identity then rows else SqlRel.project(rows, spec)

  private def limit(plain: PlainSelect, rows: Dataset[Row]): Dataset[Row] =
    applyLimit(rows, plain.getLimit, plain.getFetch, plain.getOffset)

  private[sql] def applyLimit(
      rows: Dataset[Row],
      limit: Limit,
      fetch: Fetch,
      offset: Offset,
  ): Dataset[Row] =
    val skip = skipOf(limit, offset)
    if limit != null && fetch != null then SqlConvert.unsupported(fetch)
    if uncapped(limit) && fetch == null && skip == 0 then rows
    else
      val count =
        if fetch != null then fetchCount(fetch)
        else if uncapped(limit) then Int.MaxValue
        else limitCount(limit)
      if skip == 0 then SqlRel.limit(rows, count) else SqlRel.limit(rows, count, skip)

  private[sql] def fetchCount(node: Fetch): Int =
    val params = node.getFetchParameters.asScala.map(_.toLowerCase(Locale.ROOT)).toVector
    if params.contains("ties") then SqlConvert.unsupported(node)
    if params.exists(param => param != "row" && param != "rows" && param != "only") then
      SqlConvert.unsupported(node)
    val expr = node.getExpression
    if expr == null then 1 else readCount(expr, node, "limit")

  private def skipOf(limit: Limit, offset: Offset): Int =
    val fromOffset = Option(offset).map(node => readCount(node.getOffset, node, "offset"))
    val fromLimit = Option(limit).flatMap(node =>
      Option(node.getOffset).map(expr => readCount(expr, node, "offset")),
    )
    (fromOffset, fromLimit) match
      case (Some(_), Some(_)) => SqlConvert.unsupported(limit)
      case (Some(value), None) => value
      case (None, Some(value)) => value
      case (None, None) => 0

  /** LIMIT ALL and LIMIT NULL are no cap, matching DuckDB and Postgres. */
  private def uncapped(node: Limit): Boolean =
    node == null || (node.getRowCount match
      case _: AllValue | _: NullValue => true
      case _ => false)

  private def limitCount(node: Limit): Int =
    val by = node.getByExpressions
    if by != null && by.size > 0 then SqlConvert.unsupported(node)
    readCount(node.getRowCount, node, "limit")

  private def readCount(expr: Expression, node: AnyRef, label: String): Int =
    if expr == null then SqlConvert.unsupported(node)
    val value = SqlConvert.unwrap(expr) match
      case long: LongValue => long.getValue
      case signed: SignedExpression if signed.getSign == '-' =>
        signed.getExpression match
          case long: LongValue => -long.getValue
          case parameter: JdbcParameter => readParameter(parameter, negative = true, label)
          case other => SqlConvert.unsupported(other)
      case signed: SignedExpression if signed.getSign == '+' =>
        signed.getExpression match
          case long: LongValue => long.getValue
          case parameter: JdbcParameter => readParameter(parameter, negative = false, label)
          case other => SqlConvert.unsupported(other)
      case parameter: JdbcParameter => readParameter(parameter, negative = false, label)
      case other => SqlConvert.unsupported(other)
    if value < 0L then throw ScarletFailure.user(s"$label must not be negative")
    if value > Int.MaxValue.toLong then SqlConvert.unsupported(node)
    value.toInt

  private def readParameter(
      parameter: JdbcParameter,
      negative: Boolean,
      label: String,
  ): Long =
    SqlParams.get(parameter) match
      case SqlParam.Int(value) =>
        if negative then
          try Math.negateExact(value)
          catch
            case _: ArithmeticException =>
              throw ScarletFailure.user(s"$label is out of range")
        else value
      case SqlParam.Null => throw ScarletFailure.user(s"$label must not be null")
      case _ => throw ScarletFailure.user(s"$label must be an integer")

  private def fieldsOf(rows: Dataset[Row], node: AnyRef): Vector[ColumnField] =
    WideFields.known(rows.plan).getOrElse(SqlConvert.unsupported(node))
