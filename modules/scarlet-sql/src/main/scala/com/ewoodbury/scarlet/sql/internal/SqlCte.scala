package com.ewoodbury.scarlet.sql.internal

import scala.jdk.CollectionConverters.*

import net.sf.jsqlparser.expression.Expression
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
    val fromAlias = Option(alias).flatMap(value => Option(value.getName)).filter(_.nonEmpty)
    fromAlias.getOrElse {
      SqlConvert.unwrap(entry.getExpression) match
        case column: Column if column.getColumnName != null && column.getColumnName.nonEmpty =>
          column.getColumnName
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

  /** References to `name` in a select, counting `FROM` tables, joins, and nested selects. */
  def references(select: Select, name: String): Int = select match
    case plain: PlainSelect =>
      fromItem(plain.getFromItem, name) + joins(plain, name) + nested(plain, name)
    case wrapped: ParenthesedSelect =>
      val inner =
        if wrapped.getSelect != null then wrapped.getSelect else wrapped.getPlainSelect
      if inner == null then 0 else references(inner, name)
    case set: SetOperationList =>
      Option(set.getSelects).map(_.asScala.map(arm => references(arm, name)).sum).getOrElse(0)
    case _ => 0

  private def joins(plain: PlainSelect, name: String): Int =
    val listed = plain.getJoins
    if listed == null then 0
    else listed.asScala.map(join => fromItem(join.getRightItem, name)).sum

  private def fromItem(item: FromItem, name: String): Int = Option(item) match
    case Some(table: Table) if table.getName != null && table.getName.equalsIgnoreCase(name) => 1
    case Some(wrapped: ParenthesedSelect) => references(wrapped, name)
    case _ => 0

  private def nested(plain: PlainSelect, name: String): Int =
    val where = Option(plain.getWhere).map(countSelects(_, name)).getOrElse(0)
    val selected = SqlConvert
      .itemsOf(plain)
      .map(item => countSelects(SqlConvert.expressionOf(item), name))
      .sum
    where + selected

  private def countSelects(expr: Expression, name: String): Int =
    SqlConvert.unwrap(expr) match
      case select: ParenthesedSelect => references(select, name)
      case _ => 0
