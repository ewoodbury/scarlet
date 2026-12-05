package com.ewoodbury.scarlet.sql

import scala.jdk.CollectionConverters.*

import net.sf.jsqlparser.expression.{Expression, Function, LongValue, SignedExpression}
import net.sf.jsqlparser.schema.Column
import net.sf.jsqlparser.statement.select.{Fetch, Limit, OrderByElement, PlainSelect}

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*

/**
 * Order, then project, then limit. FETCH FIRST / NEXT n ROW[S] ONLY is a limit; WITH TIES and a
 * FETCH together with LIMIT are refused. Sort still sees columns the select list drops. An ORDER
 * BY expression that is not a column, an alias, or a listed aggregate is computed on the input,
 * then dropped by the later project. A bare integer literal is a 1-based select-list position.
 * SELECT DISTINCT projects first, keeps the first copy of each projected row, then orders those
 * columns, then projects away any computed sort key, then limits. DISTINCT ON names the node. A
 * second key may descend, and a tie keeps input order. Three or more keys use the wide sort list,
 * which lowers onto ColumnStage. A float or a decimal key uses that list too. A scalar names the
 * node that asked for a tail, including DISTINCT.
 */
private[sql] object SqlFinish:

  def finish(plain: PlainSelect, prepared: SqlConvert.Prepared): SqlResult =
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
          val ordered = order(plain, unique, kept)
          SqlResult.Rows(limit(plain, project(ordered, kept)))
        else
          val ordered = order(plain, rows, spec)
          SqlResult.Rows(limit(plain, project(ordered, spec)))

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
      rows: DistCollection[WideRow],
      node: AnyRef,
  ): Vector[(Int, String)] =
    fieldsOf(rows, node).zipWithIndex.map((field, ordinal) => (ordinal, field.name))

  private def order(
      plain: PlainSelect,
      rows: DistCollection[WideRow],
      spec: Vector[(Int, String)],
  ): DistCollection[WideRow] =
    val elements = plain.getOrderByElements
    if elements == null || elements.isEmpty then rows
    else
      val (ready, keys) =
        elements.asScala.toVector.foldLeft((rows, Vector.empty[(Int, Boolean)])) {
          case ((current, keys), element) =>
            val (next, key) = sortKey(plain, element, current, spec)
            (next, keys :+ key)
        }
      applySort(ready, keys)

  private def sortKey(
      plain: PlainSelect,
      element: OrderByElement,
      rows: DistCollection[WideRow],
      spec: Vector[(Int, String)],
  ): (DistCollection[WideRow], (Int, Boolean)) =
    if element.getNullOrdering != null || element.isMysqlWithRollup then
      SqlConvert.unsupported(element)
    val (next, ordinal) = sortOrdinal(plain, element, rows, spec)
    val fields = fieldsOf(next, element)
    fields.lift(ordinal).map(_.kind) match
      case Some(kind) if sortable(kind) => (next, (ordinal, !element.isAsc))
      case _ => SqlConvert.unsupported(element)

  private def sortOrdinal(
      plain: PlainSelect,
      element: OrderByElement,
      rows: DistCollection[WideRow],
      spec: Vector[(Int, String)],
  ): (DistCollection[WideRow], Int) =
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
        val ordinal = aggregateName(function) match
          case Some(name) =>
            val found = fields.indexWhere(field => field.name.equalsIgnoreCase(name))
            if found < 0 then SqlConvert.unsupported(element) else found
          case None =>
            SqlConvert
              .selectOrdinal(function, SqlConvert.itemsOf(plain), spec)
              .getOrElse(SqlConvert.unsupported(element))
        (rows, ordinal)
      case value: LongValue =>
        val position = value.getValue
        if position >= 1L && position <= spec.size then (rows, spec(position.toInt - 1)._1)
        else SqlConvert.unsupported(element)
      case _ =>
        val (bound, ordinal) = SqlExpr.side(expr, frameOf(rows, element))
        (bound.rows, ordinal)

  private def frameOf(rows: DistCollection[WideRow], node: AnyRef): SqlConvert.Frame =
    val fields = fieldsOf(rows, node)
    val start = Iterator.from(0).find(i => !fields.exists(_.name == s"e$i")).get
    SqlConvert.Frame(rows, start, Set.empty, Map.empty)

  private def sortable(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float64 | ColumnKind.Utf8 |
        ColumnKind.Decimal(_, _) =>
      true
    case _ => false

  private def aliasOrdinal(column: Column, spec: Vector[(Int, String)]): Option[Int] =
    val name = column.getColumnName
    if name == null then None
    else spec.collectFirst { case (ordinal, alias) if alias.equalsIgnoreCase(name) => ordinal }

  private def columnOrdinal(column: Column, fields: Vector[ColumnField]): Option[Int] =
    val name = column.getColumnName
    if name == null then None
    else
      val found = fields.indexWhere(field => field.name.equalsIgnoreCase(name))
      if found < 0 then None else Some(found)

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
      rows: DistCollection[WideRow],
      keys: Vector[(Int, Boolean)],
  ): DistCollection[WideRow] =
    val fields = fieldsOf(rows, keys)
    val wideKey = keys.exists { (ordinal, _) =>
      fields.lift(ordinal).exists { field =>
        field.kind match
          case ColumnKind.Float64 | ColumnKind.Decimal(_, _) => true
          case _ => false
      }
    }
    if keys.size > 2 || wideKey then
      rows.copy(plan =
        WideRel
          .map(rows.plan)(rel => Rel.Sort(rel, SortKey.fromPairs(keys)))
          .getOrElse(Plan.WideSortOp(rows.plan, SortKey.fromPairs(keys))),
      )
    else
      keys match
        case Vector((ordinal, descending)) => rows.sortColumn(ordinal, descending)
        case Vector((ordinal, descending), (second, false)) =>
          rows.sortColumn(ordinal, descending, Some(second))
        case Vector(_, (_, true)) =>
          rows.copy(plan =
            WideRel
              .map(rows.plan)(rel => Rel.Sort(rel, SortKey.fromPairs(keys)))
              .getOrElse(Plan.WideSortOp(rows.plan, SortKey.fromPairs(keys))),
          )
        case _ => throw new IllegalArgumentException("sort needs a key")

  private def project(
      rows: DistCollection[WideRow],
      spec: Vector[(Int, String)],
  ): DistCollection[WideRow] =
    if spec.isEmpty then rows
    else
      val fields = fieldsOf(rows, spec)
      val identity =
        spec.size == fields.size && spec.zipWithIndex.forall { case ((ordinal, name), index) =>
          ordinal == index && fields(index).name == name
        }
      if identity then rows else rows.projectColumns(spec)

  private def limit(plain: PlainSelect, rows: DistCollection[WideRow]): DistCollection[WideRow] =
    val skip = skipOf(plain)
    val node = plain.getLimit
    val fetch = plain.getFetch
    if node != null && fetch != null then SqlConvert.unsupported(fetch)
    if uncapped(node) && fetch == null && skip == 0 then rows
    else
      val count =
        if fetch != null then fetchCount(fetch)
        else if uncapped(node) then Int.MaxValue
        else limitCount(node)
      if skip == 0 then rows.limitColumns(count) else rows.limitColumns(count, skip)

  private[sql] def fetchCount(node: Fetch): Int =
    val params = node.getFetchParameters.asScala.map(_.toLowerCase).toVector
    if params.contains("ties") then SqlConvert.unsupported(node)
    if params.exists(param => param != "row" && param != "rows" && param != "only") then
      SqlConvert.unsupported(node)
    val expr = node.getExpression
    if expr == null then 1 else readCount(expr, node, "limit must not be negative")

  private def skipOf(plain: PlainSelect): Int =
    val fromPlain =
      Option(plain.getOffset).map(offset => readCount(offset.getOffset, offset, negativeOffset))
    val fromLimit = Option(plain.getLimit).flatMap { limit =>
      Option(limit.getOffset).map(expr => readCount(expr, limit, negativeOffset))
    }
    (fromPlain, fromLimit) match
      case (Some(_), Some(_)) => SqlConvert.unsupported(plain.getLimit)
      case (Some(value), None) => value
      case (None, Some(value)) => value
      case (None, None) => 0

  /** LIMIT ALL and LIMIT NULL are no cap, matching DuckDB and Postgres. */
  private def uncapped(node: Limit): Boolean =
    node == null || node.isLimitAll || node.isLimitNull

  private def limitCount(node: Limit): Int =
    val by = node.getByExpressions
    if by != null && by.size > 0 then SqlConvert.unsupported(node)
    readCount(node.getRowCount, node, "limit must not be negative")

  private def readCount(expr: Expression, node: AnyRef, negative: String): Int =
    if expr == null then SqlConvert.unsupported(node)
    val value = SqlConvert.unwrap(expr) match
      case long: LongValue => long.getValue
      case signed: SignedExpression if signed.getSign == '-' =>
        signed.getExpression match
          case long: LongValue => -long.getValue
          case other => SqlConvert.unsupported(other)
      case other => SqlConvert.unsupported(other)
    if value < 0L then throw new IllegalArgumentException(negative)
    if value > Int.MaxValue.toLong then SqlConvert.unsupported(node)
    value.toInt

  private val negativeOffset: String = "offset must not be negative"

  private def fieldsOf(rows: DistCollection[WideRow], node: AnyRef): Vector[ColumnField] =
    WideFields.known(rows.plan).getOrElse(SqlConvert.unsupported(node))
