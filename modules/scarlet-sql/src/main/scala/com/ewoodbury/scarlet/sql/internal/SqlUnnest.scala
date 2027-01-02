package com.ewoodbury.scarlet.sql.internal

import java.util.Locale

import scala.jdk.CollectionConverters.*

import net.sf.jsqlparser.expression.{Alias, AnalyticExpression, Expression, Function, LongValue}
import net.sf.jsqlparser.schema.{Column, Table}
import net.sf.jsqlparser.statement.select.{Join, PlainSelect, SelectItem, TableFunction}

import com.ewoodbury.scarlet.core.ColumnKind
import com.ewoodbury.scarlet.core.internal.{ScarletFailure, WideFields}
import com.ewoodbury.scarlet.sql.internal.SqlConvert.Frame

/**
 * `unnest(list)`: one row for each element of a list.
 *
 * In FROM it reads the tables before it, as in `FROM orders o, unnest(o.items) i`. A comma, a
 * cross join and an inner join drop a row without elements. A left join `ON true` keeps it, with a
 * null element. In the select list it opens the rows that WHERE left.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Null",
    "org.wartremover.warts.ToString", // The parser prints every expression.
  ),
)
private[sql] object SqlUnnest:

  private def lower(name: String): String = name.toLowerCase(Locale.ROOT)

  /** An `unnest` join. `range` and `generate_series` are ordinary tables, not an unnest. */
  def called(join: Join): Boolean = join.getRightItem match
    case table: TableFunction => Option(table.getFunction).exists(named)
    case _ => false

  def onOf(join: Join): List[Expression] =
    Option(join.getOnExpressions).toList.flatMap(_.asScala)

  private def named(function: Function): Boolean =
    Option(function.getName).exists(name => lower(name) == WideFields.UnnestName)

  /** Whether the tables joined so far have every column that the call reads. */
  def reads(frame: Frame, table: TableFunction): Boolean =
    SqlNestedReads.in(Vector(table.getFunction)).columns.forall { column =>
      SqlFrom.owned(frame, column).isDefined || SqlNested.resolve(frame, column).isDefined
    }

  /** `chain` with the elements as its next table. */
  def linked(chain: SqlFrom.Chain, unnest: Join, reading: List[Expression]): SqlFrom.Chain =
    val (frame, name, ordinals) = join(chain.scoped, unnest, reading)
    SqlFrom.Chain(frame, chain.sides :+ SqlFrom.Side(name, ordinals, aliased = true), chain.reads)

  /**
   * The rows of `frame` beside the elements, the name of the new table, and its columns. The
   * element is one. Others hold the fields of it that `reading` or ON has, for joins that follow.
   */
  def join(
      frame: Frame,
      join: Join,
      reading: List[Expression],
  ): (Frame, String, Vector[Int]) =
    val call = join.getRightItem match
      case table: TableFunction if named(table.getFunction) => table
      case other => SqlConvert.unsupported(other)
    if join.isRight || join.isFull || join.isSemi || join.isNatural || join.isApply then
      SqlConvert.unsupported(join)
    val alias = Option(call.getAlias)
    val table = alias.map(SqlNames.alias).getOrElse(WideFields.UnnestName)
    if frame.names.exists(_.equalsIgnoreCase(table)) then
      throw ScarletFailure.user(s"table $table is already joined")
    val column = alias
      .flatMap(found => Option(found.getAliasColumns))
      .map(_.asScala.toList) match
      case None | Some(Nil) => table
      case Some(List(only)) => SqlNames.bare(only.name)
      case Some(_) => throw ScarletFailure.user("unnest gives one column")
    val tests = onOf(join)
      .filterNot(test => lower(SqlConvert.unwrap(test).toString) == "true")
    if join.isLeft && tests.nonEmpty then
      throw ScarletFailure.unsupported("a LEFT JOIN of unnest with a condition is not supported")
    val opened = open(frame, call.getFunction, column, join.isLeft)
    val at = SqlConvert.schema(opened).size - 1
    val start = opened.copy(
      names = frame.names + table,
      scopes = scopesOf(frame) :+ (table -> Vector(at)),
    )
    val ready =
      SqlNestedReads.in((reading ++ tests).toVector).columns.foldLeft(start) { (current, read) =>
        SqlNested.resolve(current, read).filter(_.base == at).fold(current) { access =>
          val (next, name) = SqlNested.compute(current, read, access, SqlNestedFrom.Hidden)
          read.setArrayConstructor(null)
          read.setColumnName(name)
          read.setTable(new Table(table))
          val shown = SqlNestedFrom.hide(next, SqlConvert.schema(current).size)
          val own = at +: Vector.range(at + 1, SqlConvert.schema(next).size)
          next.copy(rows = shown, scopes = current.scopes.dropRight(1) :+ (table -> own))
        }
      }
    val kept = if tests.isEmpty then ready else SqlPred.keep(ready, tests)
    (kept, table, Vector.range(at, SqlConvert.schema(kept).size))

  /** A frame of one table may name its columns without a scope. */
  private def scopesOf(frame: Frame): Vector[(String, Vector[Int])] =
    if frame.scopes.nonEmpty then frame.scopes
    else frame.names.toVector.map(_ -> SqlConvert.schema(frame).indices.toVector)

  /** `frame` with one row for each element, which is the last column. */
  private def open(frame: Frame, call: Function, name: String, outer: Boolean): Frame =
    SqlConvert.scalarFunction(call)
    val list = SqlConvert.arguments(call) match
      case List(only) => only
      case _ => throw ScarletFailure.user("unnest takes one list")
    val (own, ready, _) = SqlNested.where(Some(list), frame)
    val (bound, at) = SqlExpr.side(own.getOrElse(list), ready)
    SqlConvert.kindAt(bound, at) match
      case ColumnKind.List(_) => ()
      case other => throw ScarletFailure.unsupported(s"unnest of ${other.label} is not supported")
    val rows = SqlNestedFrom.hide(bound, SqlConvert.schema(frame).size)
    bound.copy(rows = SqlRel.unnest(rows, at, name, outer))

  /** The select, with the elements of an `unnest` item in a column that the item names. */
  def select(plain: PlainSelect, frame: Frame): (PlainSelect, Frame) =
    if !SqlConvert.itemsOf(plain).exists(item => callOf(item).isDefined) then (plain, frame)
    else
      val own = SqlNested.copy(plain)
      val items = SqlConvert.itemsOf(own)
      val calls = items.flatMap(callOf)
      if calls.map(call => lower(call.toString)).distinct.sizeIs > 1 then
        throw ScarletFailure.unsupported("more than one unnest in a select is not supported")
      if SqlNested.partsOf(own).exists(windowed) then
        throw ScarletFailure.unsupported("unnest beside a window function is not supported")
      calls.headOption.fold((plain, frame)) { call =>
        if own.getGroupBy != null && !grouped(own, items, call) then
          throw ScarletFailure.unsupported("unnest beside GROUP BY has to be a key of it")
        val name = call.toString + SqlNestedFrom.Hidden
        val opened = open(frame, call, name, outer = false)
        items.zipWithIndex.foreach { (item, _) =>
          callOf(item).foreach { found =>
            if item.getAlias == null then item.setAlias(new Alias(found.toString, false))
            rename(item, new Column(name))
          }
        }
        renameKeys(own, call, new Column(name))
        (own, opened)
      }

  private def callOf(item: SelectItem[?]): Option[Function] =
    SqlConvert.unwrap(SqlConvert.expressionOf(item)) match
      case function: Function if named(function) => Some(function)
      case _ => None

  private def windowed(expr: Expression): Boolean =
    SqlConvert.unwrap(expr).isInstanceOf[AnalyticExpression]

  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  private def rename(item: SelectItem[?], column: Column): Unit =
    item.asInstanceOf[SelectItem[Expression]].setExpression(column)

  private def same(expr: Expression, call: Function): Boolean =
    SqlConvert.unwrap(expr).toString.equalsIgnoreCase(call.toString)

  /** Whether a key is the call, its alias, or its place in the select list. */
  private def grouped(plain: PlainSelect, items: List[SelectItem[?]], call: Function): Boolean =
    val places = items.zipWithIndex.collect {
      case (item, at) if callOf(item).isDefined => at + 1L
    }
    val aliases = items.filter(callOf(_).isDefined).flatMap(item => Option(item.getAlias))
    Option(plain.getGroupBy.getGroupByExpressionList).toVector.flatMap(_.asScala).exists {
      case place: LongValue => places.contains(place.getValue)
      case column: Column if column.getTable == null =>
        aliases.exists(label => SqlNames.alias(label).equalsIgnoreCase(SqlNames.column(column)))
      case other: Expression => same(other, call)
    }

  /** Puts the column for the call in GROUP BY and ORDER BY. */
  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  private def renameKeys(plain: PlainSelect, call: Function, column: Column): Unit =
    Option(plain.getGroupBy).flatMap(group => Option(group.getGroupByExpressionList)).foreach {
      found =>
        val list = found.asInstanceOf[java.util.List[Expression]]
        list.replaceAll(key => if same(key, call) then column else key)
    }
    Option(plain.getOrderByElements).foreach(_.asScala.foreach { element =>
      if same(element.getExpression, call) then element.setExpression(column)
    })
