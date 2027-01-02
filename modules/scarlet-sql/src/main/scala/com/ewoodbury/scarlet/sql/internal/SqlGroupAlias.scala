package com.ewoodbury.scarlet.sql.internal

import net.sf.jsqlparser.expression.Expression
import net.sf.jsqlparser.schema.Column
import net.sf.jsqlparser.statement.select.{PlainSelect, SelectItem}

import com.ewoodbury.scarlet.core.internal.ScarletFailure

/**
 * A GROUP BY name that is not a column of the frame.
 *
 * One select alias becomes that item's expression. A real column is left as written, so the column
 * wins over an alias of the same name. Two items with the name are refused. Any other name is left
 * for the missing-column check. Matching ignores case, as column lookup does.
 */
private[sql] object SqlGroupAlias:

  def resolve(expr: Expression, plain: PlainSelect, frame: SqlConvert.Frame): Expression =
    SqlConvert.unwrap(expr) match
      case column: Column =>
        nameOf(column) match
          case Some(name) if absent(name, frame) => byAlias(name, plain).getOrElse(expr)
          case _ => expr
      case _ => expr

  /**
   * The select item a HAVING name means. Empty when the name is a column of the frame, so the
   * column wins, or when no select item uses it. Two items with the name are refused.
   */
  def expression(name: String, plain: PlainSelect, frame: SqlConvert.Frame): Option[Expression] =
    if !absent(name, frame) then None else byAlias(name, plain)

  private def nameOf(column: Column): Option[String] =
    val name = SqlNames.column(column)
    if name == null || name.isEmpty then None else Some(name)

  private def absent(name: String, frame: SqlConvert.Frame): Boolean =
    !SqlConvert.schema(frame).exists(field => field.name.equalsIgnoreCase(name))

  private def byAlias(name: String, plain: PlainSelect): Option[Expression] =
    val matched = SqlConvert.itemsOf(plain).filter(item => sameAlias(item, name))
    matched match
      case Nil => None
      case List(item) => Some(SqlConvert.expressionOf(item))
      case _ =>
        throw ScarletFailure.user(s"alias $name names more than one select item")

  private def sameAlias(item: SelectItem[?], name: String): Boolean =
    val alias = item.getAlias
    if alias == null then false
    else
      val found = SqlNames.alias(alias)
      found != null && found.nonEmpty && found.equalsIgnoreCase(name)
