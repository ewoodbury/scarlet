package com.ewoodbury.scarlet.sql.internal

import net.sf.jsqlparser.expression.*
import net.sf.jsqlparser.expression.operators.relational.{
  Between,
  ExistsExpression,
  InExpression,
  LikeExpression,
}
import net.sf.jsqlparser.schema.Column
import net.sf.jsqlparser.statement.delete.Delete
import net.sf.jsqlparser.statement.select.*

/**
 * A readable name for a SQL construct the converter refuses. The text does not include a parser
 * class name.
 *
 * Subtypes are matched before the types they extend: a qualified star before a star, and a lateral
 * select before a parenthesized query.
 */
private[sql] object SqlFault:

  def phrase(node: AnyRef): String = node match
    case _: TableFunction => "a table function here"
    case _: Function => "that function"
    case _: Delete => "DELETE"
    case _: Join => "JOIN"
    case _: CaseExpression => "CASE"
    case _: CastExpression => "CAST"
    case _: Limit => "LIMIT"
    case _: LateralSubSelect => "LATERAL"
    case _: ParenthesedSelect => "a parenthesized query"
    case _: LongValue => "an integer"
    case _: StringValue => "a string"
    case _: SignedExpression => "a signed value"
    case _: Column => "a column"
    case _: AllTableColumns => "a qualified star"
    case _: AllColumns => "a star"
    case _: IntervalExpression => "an interval"
    case _: Alias => "an alias"
    case _: Between => "BETWEEN"
    case _: ExtractExpression => "EXTRACT"
    case _: Distinct => "DISTINCT"
    case _: Fetch => "FETCH"
    case _: Top => "TOP"
    case _: OrderByElement => "ORDER BY"
    case _: AnalyticExpression => "a window function"
    case _: CollateExpression => "COLLATE"
    case _: LikeExpression => "LIKE"
    case _: InExpression => "IN"
    case _: ExistsExpression => "EXISTS"
    case _: Pivot => "PIVOT"
    case _ => "that SQL syntax"

  /**
   * A refusal that names the piece of SQL at fault, not only its kind: the phrase from [[phrase]],
   * the node's own rendering, and the line and column where the rendering is found in `source`
   * when it is present. The rendering is query text, never data from a table.
   */
  def describe(node: AnyRef, source: Option[String] = None): String =
    if node.isInstanceOf[Delete] || node.isInstanceOf[JdbcParameter] then
      s"${phrase(node)} is not supported"
    else
      val rendering = render(node)
      val place = source
        .flatMap(at => locate(at, rendering))
        .map { case (line, column) =>
          s" (line $line, column $column)"
        }
        .getOrElse("")
      s"""${phrase(node)} is not supported: "$rendering"$place"""

  @SuppressWarnings(Array("org.wartremover.warts.ToString"))
  private def render(node: AnyRef): String =
    val text =
      try node.toString
      catch case _: Exception => phrase(node)
    val flat = text.replaceAll("\\s+", " ").trim
    if flat.length > 80 then flat.take(77) + "..." else flat

  private def locate(source: String, rendering: String): Option[(Int, Int)] =
    val haystack = source.toLowerCase(java.util.Locale.ROOT)
    val firstWord = rendering.takeWhile(c => c.isLetterOrDigit || c == '_').trim
    Vector(rendering, rendering.take(40).trim, firstWord)
      .filter(_.length >= 2)
      .map { needle =>
        val at = haystack.indexOf(needle.toLowerCase(java.util.Locale.ROOT))
        if at >= 0 then
          val line = source.take(at).count(_ == '\n') + 1
          val column = at - source.lastIndexOf('\n', at - 1)
          Some((line, column))
        else None
      }
      .find(_.isDefined)
      .flatten
