package com.ewoodbury.scarlet.sql

import scala.jdk.CollectionConverters.*

import net.sf.jsqlparser.expression.LongValue
import net.sf.jsqlparser.schema.Column
import net.sf.jsqlparser.statement.select.{UnionOp as SqlUnionOp, *}

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*

/**
 * `UNION ALL`, `UNION` distinct, `INTERSECT`, `INTERSECT ALL`, `EXCEPT`, and `EXCEPT ALL` of two
 * or more compatible selects.
 *
 * Each arm is a [[PlainSelect]] that yields rows. Column kinds must match by ordinal. Names come
 * from the first arm. `UNION` distinct keeps the first copy of each tuple; nulls compare equal.
 * `INTERSECT` keeps first-seen left tuples that appear on the right. `EXCEPT` keeps first-seen
 * left tuples that do not. `INTERSECT ALL` and `EXCEPT ALL` keep or subtract copies by
 * multiplicity, in left order. An ORDER BY expression is computed, then dropped from the output; a
 * bare integer is a 1-based output position. FETCH FIRST / NEXT n ROW[S] ONLY is a limit; WITH
 * TIES and a FETCH together with LIMIT are refused. A non-recursive `WITH` binds named selects
 * first. A scalar arm is one row of that long; names come from an alias or `count`.
 */
private[sql] object SqlUnion:

  def apply(
      set: SetOperationList,
      tables: Map[String, DistCollection[WideRow]],
  ): SqlResult =
    val bound = SqlWith.bind(set, tables)
    val selects =
      Option(set.getSelects).map(_.asScala.toVector).getOrElse(Vector.empty[Select])
    val ops = Option(set.getOperations)
      .map(_.asScala.toVector)
      .getOrElse(Vector.empty[net.sf.jsqlparser.statement.select.SetOperation])
    if selects.size < 2 || ops.size != selects.size - 1 then SqlConvert.unsupported(set)
    if !ops.forall(setOp) then SqlConvert.unsupported(set)
    val rows = selects.map(select => arm(select, bound, set))
    val combined = rows match
      case first +: rest =>
        ops.zip(rest).foldLeft(first) { (left, pair) =>
          val (op, right) = pair
          combine(left, right, op, set)
        }
      case _ => SqlConvert.unsupported(set)
    SqlResult.Rows(limit(set, order(set, combined)))

  private def setOp(op: net.sf.jsqlparser.statement.select.SetOperation): Boolean =
    op match
      case _: SqlUnionOp => true
      case _: IntersectOp => true
      case _: ExceptOp => true
      case _ => false

  private def combine(
      left: DistCollection[WideRow],
      right: DistCollection[WideRow],
      op: net.sf.jsqlparser.statement.select.SetOperation,
      node: SetOperationList,
  ): DistCollection[WideRow] =
    val aligned = alignRight(left, right)
    op match
      case union: SqlUnionOp if union.isAll && !union.isDistinct => left.union(aligned)
      case _: SqlUnionOp => left.union(aligned).distinct()
      case intersect: IntersectOp => left.intersect(aligned, all = intersect.isAll)
      case except: ExceptOp => left.except(aligned, all = except.isAll)
      case _ => SqlConvert.unsupported(node)

  private def arm(
      select: Select,
      tables: Map[String, DistCollection[WideRow]],
      node: SetOperationList,
  ): DistCollection[WideRow] =
    select match
      case plain: PlainSelect => rowsOf(SqlConvert.convert(plain, tables), plain)
      case body: ParenthesedSelect =>
        val inner = body.getPlainSelect
        val nested = body.getSelect
        if inner != null then rowsOf(SqlConvert.convert(inner, tables), inner)
        else
          nested match
            case set: SetOperationList =>
              apply(set, tables) match
                case SqlResult.Rows(rows) => rows
                case SqlResult.Value(_, _) => SqlConvert.unsupported(node)
            case plain: PlainSelect => rowsOf(SqlConvert.convert(plain, tables), plain)
            case other => SqlConvert.unsupported(other)
      case set: SetOperationList =>
        apply(set, tables) match
          case SqlResult.Rows(rows) => rows
          case SqlResult.Value(_, _) => SqlConvert.unsupported(node)
      case other => SqlConvert.unsupported(other)

  private def rowsOf(
      result: SqlResult,
      plain: PlainSelect,
  ): DistCollection[WideRow] =
    result match
      case SqlResult.Rows(rows) => rows
      case SqlResult.Value(value, _) =>
        DistCollection.ofColumns(Vector(WideInput.longs(valueName(plain), Array(value))), 1)

  private def valueName(plain: PlainSelect): String =
    SqlConvert.itemsOf(plain) match
      case List(item) =>
        val alias = item.getAlias
        val name = if alias == null then null else alias.getName
        if name != null && name.nonEmpty then name else "count"
      case _ => "count"

  private def alignRight(
      left: DistCollection[WideRow],
      right: DistCollection[WideRow],
  ): DistCollection[WideRow] =
    val leftFields = fieldsOf(left)
    val rightFields = fieldsOf(right)
    if leftFields.size != rightFields.size then
      throw new IllegalArgumentException("union columns disagree")
    if !leftFields.zip(rightFields).forall((a, b) => Schema.sameKind(a.kind, b.kind)) then
      throw new IllegalArgumentException("union column kinds disagree")
    if Schema.same(leftFields, rightFields) then right
    else
      right.projectColumns(leftFields.zipWithIndex.map { (field, ordinal) =>
        (ordinal, field.name)
      })

  private def order(
      set: SetOperationList,
      rows: DistCollection[WideRow],
  ): DistCollection[WideRow] =
    val elements = set.getOrderByElements
    if elements == null || elements.isEmpty then rows
    else
      val output = fieldsOf(rows)
      val (ready, keys) =
        elements.asScala.toVector.foldLeft((rows, Vector.empty[(Int, Boolean)])) {
          case ((current, keys), element) =>
            val (next, key) = sortKey(element, current, output.size)
            (next, keys :+ key)
        }
      val sorted = ready.copy(plan =
        WideRel
          .map(ready.plan)(rel => Rel.Sort(rel, SortKey.fromPairs(keys)))
          .getOrElse(Plan.WideSortOp(ready.plan, SortKey.fromPairs(keys))),
      )
      if fieldsOf(ready).size == output.size then sorted
      else
        sorted.projectColumns(output.zipWithIndex.map((field, ordinal) => (ordinal, field.name)))

  private def sortKey(
      element: OrderByElement,
      rows: DistCollection[WideRow],
      width: Int,
  ): (DistCollection[WideRow], (Int, Boolean)) =
    if element.getNullOrdering != null || element.isMysqlWithRollup then
      SqlConvert.unsupported(element)
    val expr = element.getExpression
    if expr == null then SqlConvert.unsupported(element)
    val fields = fieldsOf(rows)
    val (next, ordinal) = SqlConvert.unwrap(expr) match
      case column: Column =>
        val name = column.getColumnName
        if name == null then SqlConvert.unsupported(element)
        else
          val found = fields.indexWhere(field => field.name.equalsIgnoreCase(name))
          if found < 0 then SqlConvert.unsupported(element) else (rows, found)
      case value: LongValue =>
        val position = value.getValue
        if position >= 1L && position <= width then (rows, position.toInt - 1)
        else SqlConvert.unsupported(element)
      case _ =>
        val (bound, computed) = SqlExpr.side(expr, frameOf(rows))
        (bound.rows, computed)
    fieldsOf(next).lift(ordinal).map(_.kind) match
      case Some(
            ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float64 | ColumnKind.Utf8 |
            ColumnKind.Decimal(_, _),
          ) =>
        (next, (ordinal, !element.isAsc))
      case _ => SqlConvert.unsupported(element)

  private def frameOf(rows: DistCollection[WideRow]): SqlConvert.Frame =
    val fields = fieldsOf(rows)
    val start = Iterator.from(0).find(i => !fields.exists(_.name == s"e$i")).get
    SqlConvert.Frame(rows, start, Set.empty, Map.empty)

  private def limit(
      set: SetOperationList,
      rows: DistCollection[WideRow],
  ): DistCollection[WideRow] =
    val skip = skipOf(set)
    val node = set.getLimit
    val fetch = set.getFetch
    if node != null && fetch != null then SqlConvert.unsupported(fetch)
    if uncapped(node) && fetch == null && skip == 0 then rows
    else
      val count =
        if fetch != null then SqlFinish.fetchCount(fetch)
        else if uncapped(node) then Int.MaxValue
        else limitCount(node)
      if skip == 0 then rows.limitColumns(count) else rows.limitColumns(count, skip)

  private def skipOf(set: SetOperationList): Int =
    val fromPlain =
      Option(set.getOffset).map(offset =>
        countOf(offset.getOffset, offset, "offset must not be negative"),
      )
    val fromLimit = Option(set.getLimit).flatMap { limit =>
      Option(limit.getOffset).map(expr => countOf(expr, limit, "offset must not be negative"))
    }
    (fromPlain, fromLimit) match
      case (Some(_), Some(_)) => SqlConvert.unsupported(set.getLimit)
      case (Some(value), None) => value
      case (None, Some(value)) => value
      case (None, None) => 0

  private def uncapped(node: net.sf.jsqlparser.statement.select.Limit): Boolean =
    node == null || node.isLimitAll || node.isLimitNull

  private def limitCount(node: net.sf.jsqlparser.statement.select.Limit): Int =
    val by = node.getByExpressions
    if by != null && by.size > 0 then SqlConvert.unsupported(node)
    countOf(node.getRowCount, node, "limit must not be negative")

  private def countOf(
      expr: net.sf.jsqlparser.expression.Expression,
      node: AnyRef,
      negative: String,
  ): Int =
    if expr == null then SqlConvert.unsupported(node)
    val value = SqlConvert.unwrap(expr) match
      case long: net.sf.jsqlparser.expression.LongValue => long.getValue
      case other => SqlConvert.unsupported(other)
    if value < 0L then throw new IllegalArgumentException(negative)
    if value > Int.MaxValue.toLong then SqlConvert.unsupported(node)
    value.toInt

  private def fieldsOf(rows: DistCollection[WideRow]): Vector[ColumnField] =
    WideFields
      .known(rows.plan)
      .getOrElse(
        throw new IllegalArgumentException("the table has no wide schema"),
      )
