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
