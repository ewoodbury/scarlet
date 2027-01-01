package com.ewoodbury.scarlet.sql.internal

import java.util.Locale

import scala.jdk.CollectionConverters.*

import net.sf.jsqlparser.expression.*
import net.sf.jsqlparser.expression.operators.relational.ExpressionList
import net.sf.jsqlparser.schema.Column
import net.sf.jsqlparser.statement.select.*

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*
import com.ewoodbury.scarlet.sql.{QueryResult, SqlParam}

/**
 * Order, then project, then limit. QUALIFY filters above the window, before order and limit, and
 * DISTINCT ON is the same filter on a `row_number()`. FETCH FIRST / NEXT n ROW[S] ONLY is a limit;
 * WITH TIES and a FETCH together with LIMIT are refused. Sort still sees columns the select list
 * drops. An ORDER BY expression that is not a column, an alias, or a listed aggregate is computed
 * on the input, then dropped by the later project. A bare integer literal is a 1-based select-list
 * position. SELECT DISTINCT projects first, keeps the first copy of each projected row, then
 * orders those columns, then projects away any computed sort key, then limits. DISTINCT ON names
 * the node. A second key may descend, and a tie keeps input order. Three or more keys use the wide
 * sort list, which lowers onto Executor. A float or a decimal key uses that list too. A scalar
 * names the node that asked for a tail, including DISTINCT.
 */
private[sql] object SqlFinish:

  def finish(plain: PlainSelect, prepared: SqlConvert.Prepared): QueryResult =
    prepared match
      case SqlConvert.Prepared.Value(result) =>
        if plain.getDistinct != null then SqlConvert.unsupported(plain.getDistinct)
        if plain.getQualify() != null then SqlConvert.unsupported(plain.getQualify())
        if hasTail(plain) then valueRows(plain, result)
        else result
      case SqlConvert.Prepared.Rows(rows, spec, origin) =>
        val filtered = qualifyFilter(plain, rows, spec, origin)
        if isSelectDistinct(plain) then
          val projected = project(filtered, spec)
          val unique = projected.distinct()
          val kept = outputSpec(unique, plain.getDistinct)
          val ordered = order(Tail(plain, kept, origin, Some(spec)), unique)
          QueryResult.Rows(limit(plain, project(ordered, kept)))
        else
          val ordered = order(Tail(plain, spec, origin, None), filtered)
          QueryResult.Rows(limit(plain, project(ordered, spec)))

  private def hasTail(plain: PlainSelect): Boolean =
    val elements = plain.getOrderByElements
    (elements != null && !elements.isEmpty) || plain.getLimit != null ||
    plain.getOffset != null || plain.getFetch != null

  /**
   * A scalar's tail. The single row sorts trivially, so an ORDER BY only names the row: the select
   * item's alias, the ordinal 1, or the same aggregate expression. LIMIT, OFFSET and FETCH then
   * drop the row, and the result is a one-column row result, so an empty limit keeps the output
   * column.
   */
  private def valueRows(plain: PlainSelect, result: QueryResult.Value): QueryResult =
    val items = SqlConvert.itemsOf(plain)
    val item = items.headOption.getOrElse(SqlConvert.unsupported(plain))
    Option(plain.getOrderByElements).foreach { elements =>
      elements.asScala.foreach { element =>
        SqlOrder.refuseTail(element)
        checkScalarKey(element, item)
      }
    }
    val name = scalarName(item)
    val input =
      result.result match
        case Some(value) => WideInput.longs(name, Array(value))
        case None => WideInput.nullableLongs(name, Array(0L), Array(false))
    val single = DatasetPlans.ofColumns(Vector(input), 1)
    QueryResult.Rows(applyLimit(single, plain.getLimit, plain.getFetch, plain.getOffset))

  private def checkScalarKey(element: OrderByElement, item: SelectItem[?]): Unit =
    val expr = SqlConvert.unwrap(element.getExpression)
    expr match
      case value: LongValue => val _ = SqlOrder.positionOrdinal(value, 1, element)
      case column: Column =>
        val name = Option(column.getColumnName).getOrElse(SqlConvert.unsupported(element))
        val alias = Option(item.getAlias).map(_.getName)
        if alias.exists(_.equalsIgnoreCase(name)) then ()
        else if alias.isEmpty && scalarName(item).equalsIgnoreCase(name) then ()
        else SqlConvert.unsupported(element)
      case function: Function =>
        if sameText(SqlConvert.expressionOf(item), function) then ()
        else SqlConvert.unsupported(element)
      case _ => SqlConvert.unsupported(element)

  private def scalarName(item: SelectItem[?]): String =
    Option(item.getAlias).flatMap(alias => Option(alias.getName).filter(_.nonEmpty)).getOrElse {
      SqlConvert.expressionOf(item) match
        case function: Function if star(function) => "count_star()"
        case other => String.valueOf(other).toLowerCase(Locale.ROOT)
    }

  private def isSelectDistinct(plain: PlainSelect): Boolean =
    val node = plain.getDistinct
    if node == null then false
    else
      val on = node.getOnSelectItems
      if on != null && !on.isEmpty then false
      else true

  /** The `DISTINCT ON` expressions, when the select names them. */
  private def distinctOn(plain: PlainSelect): Option[Vector[Expression]] =
    Option(plain.getDistinct).flatMap { node =>
      Option(node.getOnSelectItems)
        .filter(_.size > 0)
        .map(_.asScala.toVector.map(SqlConvert.expressionOf))
    }

  /**
   * `QUALIFY` filters above the window and below `ORDER BY` and `LIMIT`. It may read a window call
   * directly, an alias of the select list, or a named `WINDOW`. `DISTINCT ON` is the same question
   * in other words: keep the first row of each `ON` group in the `ORDER BY` order, which is
   * `row_number() OVER (PARTITION BY ...)` filtered to one, the same plan as `QUALIFY`.
   */
  private def qualifyFilter(
      plain: PlainSelect,
      rows: Dataset[Row],
      spec: Vector[(Int, String)],
      origin: SqlConvert.Origin,
  ): Dataset[Row] =
    if plain.getQualify() != null then
      val qualify = plain.getQualify()
      if !hasWindow(qualify, plain, rows, origin) then SqlConvert.unsupported(qualify)
      SqlPred.predicate(qualify, qualifyFrame(plain, rows, spec, origin, Some(qualify))).rows
    else
      distinctOn(plain).fold(rows) { onExprs =>
        distinctOnFilter(plain, rows, spec, origin, onExprs)
      }

  private def distinctOnFilter(
      plain: PlainSelect,
      rows: Dataset[Row],
      spec: Vector[(Int, String)],
      origin: SqlConvert.Origin,
      onExprs: Vector[Expression],
  ): Dataset[Row] =
    val elements =
      Option(plain.getOrderByElements).fold(Vector.empty[OrderByElement])(_.asScala.toVector)
    if elements.size < onExprs.size then SqlConvert.unsupported(plain.getDistinct)
    val prefix = elements.take(onExprs.size)
    val rest = elements.drop(onExprs.size)
    prefix.zip(onExprs).foreach { case (element, onExpr) =>
      if !element.isAsc || !sameExpr(element.getExpression, onExpr) then
        SqlConvert.unsupported(plain.getDistinct)
    }
    val analytic = new AnalyticExpression()
    analytic.setName("row_number")
    analytic.setType(AnalyticType.OVER)
    analytic.setPartitionExpressionList(new ExpressionList[Expression](onExprs.asJava))
    if rest.nonEmpty then
      analytic.setOrderByElements(new java.util.ArrayList[OrderByElement](rest.asJava))
    val (bound, ordinal) = SqlWindow.bind(analytic, qualifyFrame(plain, rows, spec, origin, None))
    bound.filter(ordinal, ColumnCompare(CompareOp.Eq, ColumnLiteral.Int64(1L))).rows

  private def sameExpr(left: Expression, right: Expression): Boolean =
    left != null && right != null && String.valueOf(left).equalsIgnoreCase(String.valueOf(right))

  /**
   * The rows of the prepared select, with a select alias copied under its name when `expr` reads
   * it.
   */
  private def qualifyFrame(
      plain: PlainSelect,
      rows: Dataset[Row],
      spec: Vector[(Int, String)],
      origin: SqlConvert.Origin,
      expr: Option[Expression],
  ): SqlConvert.Frame =
    val fields = SqlConvert.fieldsOf(rows)
    val base = origin.frame.copy(rows = rows, windowed = true, next = fields.size)
    expr.fold(base) { wanted =>
      val names = SqlNestedReads
        .in(Vector(wanted))
        .columns
        .filter(column => column.getTable == null)
        .flatMap(column => Option(column.getColumnName))
        .toSet
      SqlConvert.itemsOf(plain).foldLeft(base) { case (current, item) =>
        SqlGroup.aliasOf(item).fold(current) { alias =>
          val taken = SqlConvert.fieldsOf(current.rows).exists(_.name.equalsIgnoreCase(alias))
          if taken || !names.exists(_.equalsIgnoreCase(alias)) then current
          else
            spec.indexWhere(_._2.equalsIgnoreCase(alias)) match
              case -1 => current
              case index =>
                spec.lift(index) match
                  case None => current
                  case Some((ordinal, _)) =>
                    val (flagged, absent) = current.bind(ColumnExpr.IsNull(ordinal))
                    val bound = flagged.bind(ColumnExpr.Case(absent, None, Some(ordinal)), alias)
                    bound.groups.fold(bound) { groups =>
                      val at = SqlConvert.fieldsOf(bound.rows).size - 1
                      bound.copy(groups =
                        Some(
                          groups.copy(aliases =
                            groups.aliases + (alias.toLowerCase(Locale.ROOT) -> at),
                          ),
                        ),
                      )
                    }
        }
      }
    }

  /**
   * Whether `expr` reads a window call, directly, through a select-list alias, or as a column a
   * query below computed, as in a CTE that selects a `row_number()` under a name.
   */
  private def hasWindow(
      expr: Expression,
      plain: PlainSelect,
      rows: Dataset[Row],
      origin: SqlConvert.Origin,
  ): Boolean =
    val scan = new QualifyScan
    val _ = expr.accept(scan, ())
    if scan.windows then true
    else
      val inputNames = origin.frame.input.map(_.name.toLowerCase(Locale.ROOT)).toSet
      val preparedNames = SqlConvert.fieldsOf(rows).map(_.name.toLowerCase(Locale.ROOT)).toSet
      SqlNestedReads.in(Vector(expr)).columns.exists { column =>
        if column.getTable != null then false
        else
          Option(column.getColumnName).fold(false) { raw =>
            val name = raw.toLowerCase(Locale.ROOT)
            (preparedNames.contains(name) && !inputNames.contains(name)) ||
            SqlConvert.itemsOf(plain).exists { item =>
              SqlGroup.aliasOf(item).exists(alias => alias.equalsIgnoreCase(raw)) &&
              windowed(SqlConvert.expressionOf(item))
            }
          }
      }

  private def windowed(expr: Expression): Boolean =
    val scan = new QualifyScan
    val _ = expr.accept(scan, ())
    scan.windows

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private final class QualifyScan extends ExpressionVisitorAdapter[Unit]:
    var windows: Boolean = false

    override def visit[S](analytic: AnalyticExpression, context: S): Unit =
      windows = true
      enter(
        Vector(
          analytic.getExpression,
          analytic.getFilterExpression,
          analytic.getOffset,
          analytic.getDefaultValue,
        ) ++
          Option(analytic.getPartitionExpressionList).toVector.flatMap(_.asScala) ++
          Option(analytic.getOrderByElements).toVector.flatMap(_.asScala).map(_.getExpression) ++
          Option(analytic.getWindowDefinition).toVector.flatMap(SqlNested.windowed),
      )

    private def enter(exprs: Vector[Expression]): Unit =
      exprs.filter(_ != null).foreach { expr =>
        val _ = expr.accept(this, ())
      }

  private def outputSpec(
      rows: Dataset[Row],
      node: AnyRef,
  ): Vector[(Int, String)] =
    SqlConvert.identitySpec(fieldsOf(rows, node))

  /** What a sort key resolves against. `listed` is the select list before DISTINCT moved it. */
  private final case class Tail(
      plain: PlainSelect,
      spec: Vector[(Int, String)],
      origin: SqlConvert.Origin,
      listed: Option[Vector[(Int, String)]],
  ):
    def distinct: Boolean = listed.isDefined

    /**
     * The sorted rows' ordinal of an input column, or None when they do not hold it. Rows that are
     * still the input keep every column. A group or a DISTINCT keeps the ones the select lists.
     */
    def place(source: Int): Option[Int] =
      (origin, listed) match
        case (SqlConvert.Origin.Input(_), None) => Some(source)
        case (SqlConvert.Origin.Input(_), Some(before)) => at(before.indexWhere(_._1 == source))
        case (SqlConvert.Origin.Grouped(frame), _) =>
          at(SqlConvert.itemsOf(plain).indexWhere { item =>
            SqlConvert.unwrap(SqlConvert.expressionOf(item)) match
              case column: Column => SqlFrom.owned(frame, column).contains(source)
              case _ => false
          })

    private def at(index: Int): Option[Int] = spec.lift(index).map(_._1)

  private def order(tail: Tail, rows: Dataset[Row]): Dataset[Row] =
    val elements = tail.plain.getOrderByElements
    if elements == null || elements.isEmpty then rows
    else
      val (ready, keys) = SqlOrder.sortKeys(elements.asScala.toVector, rows) {
        (element, current) =>
          sortKey(tail, element, current)
      }
      applySort(ready, keys)

  private def sortKey(
      tail: Tail,
      element: OrderByElement,
      rows: Dataset[Row],
  ): (Dataset[Row], (Int, Boolean, Boolean)) =
    SqlOrder.refuseTail(element)
    val (next, ordinal) = sortOrdinal(tail, element, rows)
    val fields = fieldsOf(next, element)
    fields.lift(ordinal).map(_.kind) match
      case Some(kind) if sortable(kind) =>
        (next, (ordinal, !element.isAsc, SqlOrder.nullsFirst(element)))
      case Some(kind) => throw ScarletFailure.unsupported(s"sort by $kind is not supported")
      case None => SqlConvert.unsupported(element)

  private def sortOrdinal(
      tail: Tail,
      element: OrderByElement,
      rows: Dataset[Row],
  ): (Dataset[Row], Int) =
    val expr = element.getExpression
    if expr == null then SqlConvert.unsupported(element)
    val fields = fieldsOf(rows, element)
    SqlConvert.unwrap(expr) match
      case column: Column =>
        SqlFrom.requireTable(tail.origin.frame, column)
        val found = SqlFrom.qualified(tail.origin.frame, column) match
          case Some(source) => tail.place(source)
          case None if SqlFrom.isQualified(column) => None
          case None =>
            requireOneItem(tail, column)
            aliasOrdinal(column, tail)
              .orElse(inputOrdinal(tail, column))
              .orElse(columnOrdinal(column, fields))
        (rows, found.getOrElse(SqlConvert.unsupported(element)))
      case function: Function =>
        functionOrdinal(tail, element, function, rows)
      case value: LongValue =>
        val index = SqlOrder.positionOrdinal(value, tail.spec.size, element)
        tail.spec
          .lift(index)
          .map(pair => (rows, pair._1))
          .getOrElse(SqlConvert.unsupported(element))
      case _ => computedOrdinal(tail, element, expr, rows)

  /**
   * A function key is the select item that computes it, else a function computed on the rows a
   * DISTINCT kept. Two sums have one name, so an aggregate is matched by what it reads. Anything
   * that reads an unselected column is refused with ORDER BY named, not computed on the input.
   */
  private def functionOrdinal(
      tail: Tail,
      element: OrderByElement,
      function: Function,
      rows: Dataset[Row],
  ): (Dataset[Row], Int) =
    val items = SqlConvert.itemsOf(tail.plain)
    SqlConvert
      .selectOrdinal(function, items, tail.spec, tail.origin.frame)
      .orElse(textOrdinal(function, items, tail.spec))
      .orElse(hiddenOrdinal(tail, function, fieldsOf(rows, element))) match
      case Some(ordinal) => (rows, ordinal)
      case None
          if (tail.distinct && !aggregate(function)) ||
            (!tail.distinct && tail.origin.frame.groups.isDefined) =>
        computedOrdinal(tail, element, function, rows)
      case None => SqlConvert.unsupported(element)

  /**
   * An aggregate that only HAVING reads is a column of the group, under the aggregate's name. The
   * name says which one it is only when nothing else in the statement uses it.
   */
  private def hiddenOrdinal(
      tail: Tail,
      function: Function,
      fields: Vector[ColumnField],
  ): Option[Int] =
    val key = String.valueOf(function).toLowerCase(Locale.ROOT)
    val call = s"${function.getName}(".toLowerCase(Locale.ROOT)
    val having = String.valueOf(tail.plain.getHaving).toLowerCase(Locale.ROOT)
    val others = SqlConvert.itemsOf(tail.plain).map(String.valueOf).mkString(" ")
    val alone = having.contains(key) && !having.replace(key, "").contains(call) &&
      !others.toLowerCase(Locale.ROOT).contains(call)
    if alone && aggregate(function) then SqlOrder.namedOrdinal(fields, function.getName) else None

  private def textOrdinal(
      function: Function,
      items: List[SelectItem[?]],
      spec: Vector[(Int, String)],
  ): Option[Int] =
    items.zip(spec).collectFirst {
      case (item, (ordinal, _)) if sameText(SqlConvert.expressionOf(item), function) => ordinal
    }

  /**
   * An expression over the rows being sorted. Input rows still tell two inputs' columns apart.
   * After a group or a DISTINCT only names are left, so a column whose name finds another one is
   * refused.
   */
  private def computedOrdinal(
      tail: Tail,
      element: OrderByElement,
      expr: Expression,
      rows: Dataset[Row],
  ): (Dataset[Row], Int) =
    // An expression over aggregates that the select list computes is that item's column.
    if tail.origin.isInstanceOf[SqlConvert.Origin.Grouped] then
      val matched = SqlConvert.selectOrdinal(
        expr,
        SqlConvert.itemsOf(tail.plain),
        tail.spec,
        tail.origin.frame,
      )
      if matched.isDefined then return (rows, matched.get)
    val fields = fieldsOf(rows, element)
    val named = SqlConvert.frameOf(rows, fields)
    val frame = (tail.origin, tail.distinct) match
      case (SqlConvert.Origin.Input(input), false) =>
        named.copy(
          names = input.names,
          scopes = input.scopes,
          keptKeys = input.keptKeys,
          tables = input.tables,
          windows = input.windows,
          groups = input.groups,
          windowed = input.windowed,
        )
      case _ =>
        SqlCommaLink.columnsIn(expr).foreach { column =>
          SqlFrom.requireTable(tail.origin.frame, column)
          SqlFrom.qualified(tail.origin.frame, column).foreach { source =>
            if tail.place(source) != columnOrdinal(column, fields) then
              throw ScarletFailure.unsupported(
                s"ORDER BY an expression on $column, which the select list drops or renames, " +
                  "is not supported",
              )
          }
        }
        named
    val bound =
      if !tail.distinct then SqlExpr.side(expr, frame)
      else
        try SqlExpr.side(expr, frame)
        catch case _: IllegalArgumentException => SqlConvert.unsupported(element)
    (bound._1.rows, bound._2)

  private def sortable(kind: ColumnKind): Boolean = SqlConvert.sortableKind(kind)

  private def aliasOrdinal(column: Column, tail: Tail): Option[Int] =
    val name = column.getColumnName
    if name == null then None
    else
      val explicit = SqlConvert.itemsOf(tail.plain).zipWithIndex.collectFirst {
        case (item, index)
            if Option(item.getAlias).exists(alias => name.equalsIgnoreCase(alias.getName)) =>
          index
      }
      explicit
        .flatMap(index => tail.spec.lift(index).map(_._1))
        .orElse(
          tail.spec.collectFirst {
            case (ordinal, alias) if alias.equalsIgnoreCase(name) => ordinal
          },
        )

  /** Two select items that are different columns of one name are a tie, as in the select list. */
  private def requireOneItem(tail: Tail, column: Column): Unit =
    val name = column.getColumnName
    val same = SqlConvert.itemsOf(tail.plain).flatMap { item =>
      SqlConvert.unwrap(SqlConvert.expressionOf(item)) match
        case listed: Column if item.getAlias == null && name != null =>
          if name.equalsIgnoreCase(listed.getColumnName) then
            SqlFrom.owned(tail.origin.frame, listed)
          else None
        case _ => None
    }
    if same.distinct.sizeIs > 1 then
      throw ScarletFailure.user(s"column $name is on both sides of the join")

  /** An unqualified name both sides of a join have is refused, as it is in the select list. */
  private def inputOrdinal(tail: Tail, column: Column): Option[Int] =
    (tail.origin, tail.distinct) match
      case (SqlConvert.Origin.Input(frame), false) => SqlFrom.owned(frame, column)
      case _ => None

  private def columnOrdinal(column: Column, fields: Vector[ColumnField]): Option[Int] =
    Option(column.getColumnName).flatMap(name => SqlOrder.namedOrdinal(fields, name))

  /** `count(*)` has no column to compare. */
  private def sameText(item: Expression, key: Function): Boolean = item match
    case listed: Function if star(listed) => star(key)
    case other => String.valueOf(other) == String.valueOf(key)

  private def star(function: Function): Boolean =
    "count".equalsIgnoreCase(function.getName) && SqlConvert.countStar(function)

  private def aggregate(function: Function): Boolean =
    Option(function.getName).exists { name =>
      Set(
        "count",
        "sum",
        "min",
        "max",
        "avg",
        "stddev",
        "stddev_samp",
        "stddev_pop",
        "variance",
        "var_samp",
        "var_pop",
      )(name.toLowerCase(Locale.ROOT))
    }

  private def applySort(
      rows: Dataset[Row],
      keys: Vector[(Int, Boolean, Boolean)],
  ): Dataset[Row] =
    val fields = fieldsOf(rows, keys)
    val wideKey = keys.exists { (ordinal, _, _) =>
      fields.lift(ordinal).exists { field =>
        field.kind match
          case ColumnKind.Float64 | ColumnKind.Decimal(_, _) => true
          case _ => false
      }
    }
    // The narrow `SqlRel.sort` keys carry only a direction, so a key that puts nulls first
    // takes the wide `Rel.Sort`, whose keys carry `nullsFirst`.
    if keys.size > 2 || wideKey || keys.exists(_._3) then
      DatasetPlans(WideRel.map(rows.plan)(rel => Rel.Sort(rel, SortKey.fromTriples(keys))))
    else
      keys match
        case Vector((ordinal, descending, _)) => SqlRel.sort(rows, ordinal, descending)
        case Vector((ordinal, descending, _), (second, false, _)) =>
          SqlRel.sort(rows, ordinal, descending, Some(second))
        case Vector(_, (_, true, _)) =>
          DatasetPlans(WideRel.map(rows.plan)(rel => Rel.Sort(rel, SortKey.fromTriples(keys))))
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
