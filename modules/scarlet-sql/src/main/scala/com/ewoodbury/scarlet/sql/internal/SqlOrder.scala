package com.ewoodbury.scarlet.sql.internal

import net.sf.jsqlparser.expression.LongValue
import net.sf.jsqlparser.statement.select.OrderByElement

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.{ColumnField, Row}

/**
 * ORDER BY steps shared by [[SqlFinish]] and [[SqlUnion]]: the null-ordering and rollup refusal,
 * the 1-based position check, and the case-insensitive name lookup. The unsortable-kind refusal
 * differs between the two callers and stays in each.
 */
private[sql] object SqlOrder:

  /** Refuses a MySQL rollup tail; `NULLS FIRST` and `NULLS LAST` are both honoured. */
  def refuseTail(element: OrderByElement): Unit =
    if element.isMysqlWithRollup then SqlConvert.unsupported(element)

  /** Whether this key puts nulls before the present values, in either direction. */
  def nullsFirst(element: OrderByElement): Boolean =
    Option(element.getNullOrdering).contains(OrderByElement.NullOrdering.NULLS_FIRST)

  def positionOrdinal(value: LongValue, width: Int, element: OrderByElement): Int =
    val position = value.getValue
    if position >= 1L && position <= width then (position - 1L).toInt
    else SqlConvert.unsupported(element)

  def namedOrdinal(fields: Vector[ColumnField], name: String): Option[Int] =
    val found = fields.indexWhere(field => field.name.equalsIgnoreCase(name))
    if found < 0 then None else Some(found)

  /** Fold ORDER BY elements through `key`, threading the (possibly widened) dataset. */
  def sortKeys(
      elements: Vector[OrderByElement],
      rows: Dataset[Row],
  )(
      key: (OrderByElement, Dataset[Row]) => (Dataset[Row], (Int, Boolean, Boolean)),
  ): (Dataset[Row], Vector[(Int, Boolean, Boolean)]) =
    elements.foldLeft((rows, Vector.empty[(Int, Boolean, Boolean)])) {
      case ((current, keys), element) =>
        val (next, found) = key(element, current)
        (next, keys :+ found)
    }
