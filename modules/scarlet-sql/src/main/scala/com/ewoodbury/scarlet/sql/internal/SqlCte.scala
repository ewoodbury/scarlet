package com.ewoodbury.scarlet.sql.internal

import java.util.concurrent.atomic.AtomicInteger

import scala.jdk.CollectionConverters.*

import net.sf.jsqlparser.expression.{Expression, ExpressionVisitorAdapter, TrimFunction}
import net.sf.jsqlparser.schema.{Column, Table}
import net.sf.jsqlparser.statement.select.*

import com.ewoodbury.scarlet.core.ColumnField
import com.ewoodbury.scarlet.core.internal.ScarletFailure

/** Name and reference-count steps shared by [[SqlWith]] and [[SqlRecursive]]. */
private[sql] object SqlCte:

  def nameOf(item: WithItem[?]): String =
    val raw =
      Option(item.getUnquotedAliasName).filter(_.nonEmpty).orElse(Option(item.getAliasName))
    raw.filter(_.nonEmpty).getOrElse(SqlConvert.unsupported(item))

  def aliasName(entry: SelectItem[?], node: WithItem[?]): String =
    val alias = entry.getAlias
    val fromAlias =
      Option(alias).flatMap(value => Option(SqlNames.alias(value))).filter(_.nonEmpty)
    fromAlias.getOrElse {
      SqlConvert.unwrap(entry.getExpression) match
        case column: Column
            if SqlNames.column(column) != null && SqlNames.column(column).nonEmpty =>
          SqlNames.column(column)
        case _ => SqlConvert.unsupported(node)
    }

  /** Column names for a CTE from its alias list, falling back to the given field names. */
  def cteNames(
      item: WithItem[?],
      fields: Vector[ColumnField],
  ): Vector[String] =
    val listed = Option(item.getWithItemList)
      .map(_.asScala.toVector)
      .getOrElse(Vector.empty[SelectItem[?]])
    if listed.isEmpty then fields.map(_.name)
    else if listed.size != fields.size then throw ScarletFailure.user("CTE columns disagree")
    else listed.map(entry => aliasName(entry, item))

  /**
   * References to `name` in a select, counting `FROM` tables, joins, and nested selects. `deep`
   * also counts selects inside a larger expression, such as `a = 1 and b = (select ..)`.
   */
  def references(select: Select, name: String, deep: Boolean = false): Int =
    new References(name, deep).in(select)

  private final class References(name: String, deep: Boolean)
      extends ExpressionVisitorAdapter[Unit]:
    private val nested = new AtomicInteger(0)

    def in(select: Select): Int = select match
      case plain: PlainSelect =>
        val joins = Option(plain.getJoins).map(_.asScala.toVector).getOrElse(Vector.empty[Join])
        val on =
          joins.flatMap(join => Option(join.getOnExpressions).toVector.flatMap(_.asScala.toVector))
        val shallow = SqlConvert.itemsOf(plain).map(SqlConvert.expressionOf) ++
          Option(plain.getWhere)
        val rest = if deep then on ++ Option(plain.getHaving) else Vector.empty[Expression]
        fromItem(plain.getFromItem) + joins.map(join => fromItem(join.getRightItem)).sum +
          (shallow ++ rest).map(inExpression).sum
      case wrapped: ParenthesedSelect =>
        val inner =
          if wrapped.getSelect != null then wrapped.getSelect else wrapped.getPlainSelect
        if inner == null then 0 else in(inner)
      case set: SetOperationList =>
        Option(set.getSelects).map(_.asScala.map(in).sum).getOrElse(0)
      case _ => 0

    private def fromItem(item: FromItem): Int = Option(item) match
      case Some(table: Table) =>
        val found = SqlNames.table(table)
        if found != null && found.equalsIgnoreCase(name) then 1 else 0
      case Some(wrapped: ParenthesedSelect) => in(wrapped)
      case _ => 0

    private def inExpression(expr: Expression): Int =
      if deep then
        val counter = new References(name, deep)
        val _ = expr.accept(counter, name)
        counter.nested.get()
      else
        SqlConvert.unwrap(expr) match
          case select: ParenthesedSelect => in(select)
          case _ => 0

    override def visit[S](select: ParenthesedSelect, context: S): Unit =
      val _ = nested.addAndGet(in(select))
    override def visit[S](select: Select, context: S): Unit =
      val _ = nested.addAndGet(in(select))
    override def visit[S](trim: TrimFunction, context: S): Unit =
      SqlString.inputs(trim).foreach(expr => { val _ = expr.accept(this, context) })
