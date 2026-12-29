package com.ewoodbury.scarlet.sql.internal

import net.sf.jsqlparser.expression.LongValue
import net.sf.jsqlparser.statement.select.OrderByElement

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.internal.ScarletFailure
import com.ewoodbury.scarlet.core.{ColumnField, Row}

/**
 * ORDER BY steps shared by [[SqlFinish]] and [[SqlUnion]]: the null-ordering and rollup refusal,
 * the 1-based position check, and the case-insensitive name lookup. The unsortable-kind refusal
 * differs between the two callers and stays in each.
 */
private[sql] object SqlOrder:

  def refuseTail(element: OrderByElement): Unit =
    // Nulls already sort last for ascending and descending keys, so NULLS LAST asks for the
    // order Scarlet already produces. NULLS FIRST asks for a different order and stays refused.
    if Option(element.getNullOrdering).contains(OrderByElement.NullOrdering.NULLS_FIRST) then
      throw ScarletFailure.unsupported("NULLS FIRST is not supported")
    if element.isMysqlWithRollup then SqlConvert.unsupported(element)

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
      key: (OrderByElement, Dataset[Row]) => (Dataset[Row], (Int, Boolean)),
  ): (Dataset[Row], Vector[(Int, Boolean)]) =
    elements.foldLeft((rows, Vector.empty[(Int, Boolean)])) { case ((current, keys), element) =>
      val (next, found) = key(element, current)
      (next, keys :+ found)
    }
