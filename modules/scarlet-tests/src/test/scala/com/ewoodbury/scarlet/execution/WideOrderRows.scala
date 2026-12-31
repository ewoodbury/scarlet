package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * Test oracle for a wide sort or limit. Sort is a stable `sortWith` over cells: nulls last in both
 * directions, present values compared by kind, and a later key (or original position) breaks a
 * tie. This does not call [[WideOrderSupport.sortRows]].
 */
private[execution] object WideOrderRows:

  def sort(plan: Plan[Row]): Seq[Partition[Row]] = plan match
    case Plan.RelOp(Rel.Sort(input, keys, None), sources) =>
      val rows =
        ExecutionService.get
          .executePartitions(Plan.RelOp[Row](input, sources))
          .flatMap(_.data)
          .toVector
      val sorted = rows.zipWithIndex
        .sortWith { case ((left, leftAt), (right, rightAt)) =>
          val compared = keys.foldLeft(0) { (state, key) =>
            if state != 0 then state
            else
              val SortKey(ordinal, descending, nullsFirst) = key
              order(left, right, ordinal, descending, nullsFirst)
          }
          if compared != 0 then compared < 0 else leftAt < rightAt
        }
        .map((row, _) => row)
      Seq(Partition(sorted))
    case other =>
      throw new IllegalArgumentException(
        s"expected a wide sort, found ${other.getClass.getSimpleName}",
      )

  def limit(plan: Plan[Row]): Seq[Partition[Row]] = plan match
    case Plan.RelOp(Rel.Limit(input, count, skip), sources) =>
      val rows = ExecutionService.get
        .executePartitions(Plan.RelOp[Row](input, sources))
        .iterator
        .flatMap(_.data.iterator)
        .toVector
      require(count >= 0, "limit must not be negative")
      require(skip >= 0, "offset must not be negative")
      Seq(Partition(rows.iterator.drop(skip).take(count).toVector))
    case other =>
      throw new IllegalArgumentException(
        s"expected a wide limit, found ${other.getClass.getSimpleName}",
      )

  private def order(
      left: Row,
      right: Row,
      ordinal: Int,
      descending: Boolean,
      nullsFirst: Boolean,
  ): Int =
    val leftCell = cellAt(left, ordinal)
    val rightCell = cellAt(right, ordinal)
    (leftCell, rightCell) match
      case (Cell.Null, Cell.Null) => 0
      case (Cell.Null, _) => if nullsFirst then -1 else 1
      case (_, Cell.Null) => if nullsFirst then 1 else -1
      case (presentLeft, presentRight) =>
        val compared = present(presentLeft, presentRight)
        if descending then -compared else compared

  private def present(left: Cell, right: Cell): Int = (left, right) match
    case (Cell.Int32(a), Cell.Int32(b)) => Integer.compare(a, b)
    case (Cell.Int64(a), Cell.Int64(b)) => java.lang.Long.compare(a, b)
    case (Cell.Date(a), Cell.Date(b)) => Integer.compare(a, b)
    case (Cell.Timestamp(a), Cell.Timestamp(b)) => java.lang.Long.compare(a, b)
    case (Cell.Float64(a), Cell.Float64(b)) => java.lang.Double.compare(a, b)
    case (Cell.Float32(a), Cell.Float32(b)) => java.lang.Float.compare(a, b)
    case (Cell.Utf8(a), Cell.Utf8(b)) => TextRule.compare(a, b)
    case (Cell.Decimal(_, leftScale, leftValue), Cell.Decimal(_, rightScale, rightValue)) =>
      DecimalRules.compare(leftValue, leftScale, rightValue, rightScale)
    case (Cell.Bool(a), Cell.Bool(b)) => java.lang.Boolean.compare(a, b)
    case (a, b) => throw new IllegalArgumentException(s"sort cells are $a and $b")

  private def cellAt(row: Row, ordinal: Int): Cell =
    row.cells.lift(ordinal).getOrElse {
      throw new IllegalArgumentException(s"column $ordinal outside width ${row.cells.size}")
    }
