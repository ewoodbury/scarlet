package com.ewoodbury.scarlet.sql.internal

import net.sf.jsqlparser.statement.select.{
  ParenthesedSelect,
  PlainSelect,
  Select,
  SetOperationList,
}

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.sql.QueryResult

/**
 * A parenthesized statement.
 *
 * Extra parentheses do not change the inner select. `ORDER BY` and `LIMIT` written on the
 * parentheses apply after the inner query. A `WITH` on the parentheses is the inner query's
 * `WITH`. `INTERSECT` still binds tighter than `UNION` and `EXCEPT` unless the parentheses group
 * those operators the other way.
 */
private[sql] object SqlParens:

  def opened(
      wrapped: ParenthesedSelect,
      tables: Map[String, Dataset[Row]],
      explainOnly: Boolean,
  ): QueryResult =
    if wrapped.getPivot != null || wrapped.getUnPivot != null then SqlConvert.unsupported(wrapped)
    if wrapped.getSampleClause != null then SqlConvert.unsupported(wrapped)
    val inner = wrapped.getSelect
    if inner == null then SqlConvert.unsupported(wrapped)
    carryWith(wrapped, inner)
    val result = inner match
      case nested: ParenthesedSelect => opened(nested, tables, explainOnly)
      case plain: PlainSelect => SqlConvert.convert(plain, tables, explainOnly)
      case set: SetOperationList => SqlUnion(set, tables, explainOnly)
      case _ => SqlConvert.unsupported(wrapped)
    result match
      case QueryResult.Rows(rows) =>
        QueryResult.Rows(
          SqlUnion.arrange(
            rows,
            wrapped.getOrderByElements,
            wrapped.getLimit,
            wrapped.getFetch,
            wrapped.getOffset,
          ),
        )
      case value: QueryResult.Value =>
        if tail(wrapped) then SqlConvert.unsupported(wrapped) else value

  /**
   * A `WITH` written outside the parentheses belongs to the inner select. The parsed statement is
   * cached, so a second run sees the same list already carried down and leaves it.
   */
  private[sql] def carryWith(outer: Select, inner: Select): Unit =
    val items = outer.getWithItemsList
    if items == null || items.isEmpty then ()
    else
      val present = inner.getWithItemsList
      if present == null || present.isEmpty then inner.setWithItemsList(items)
      else if !(present eq items) then SqlConvert.unsupported(outer)

  private def tail(select: Select): Boolean =
    val elements = select.getOrderByElements
    (elements != null && !elements.isEmpty) ||
    select.getLimit != null ||
    select.getOffset != null ||
    select.getFetch != null
