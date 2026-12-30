package com.ewoodbury.scarlet.parquet.internal

import scala.annotation.tailrec

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/** Ordered bounds collection and the int/long range scans, moved from ParquetPredicateEval. */
private[parquet] object ParquetOrderedBounds:

  private final case class OrderedBounds(
      low: Long,
      lowInclusive: Boolean,
      high: Long,
      highInclusive: Boolean,
      hasLow: Boolean,
      hasHigh: Boolean,
  )

  private val Unbounded = OrderedBounds(0L, false, 0L, false, hasLow = false, hasHigh = false)

  private def addBound(
      bounds: OrderedBounds,
      op: TableCompareOp,
      value: Long,
  ): Option[OrderedBounds] =
    op match
      case TableCompareOp.Gt => Some(raiseLow(bounds, value, inclusive = false))
      case TableCompareOp.Ge => Some(raiseLow(bounds, value, inclusive = true))
      case TableCompareOp.Lt => Some(lowerHigh(bounds, value, inclusive = false))
      case TableCompareOp.Le => Some(lowerHigh(bounds, value, inclusive = true))
      case TableCompareOp.Eq =>
        Some(lowerHigh(raiseLow(bounds, value, inclusive = true), value, inclusive = true))
      case TableCompareOp.Ne | TableCompareOp.Like | TableCompareOp.Unlike => None

  private def raiseLow(bounds: OrderedBounds, value: Long, inclusive: Boolean): OrderedBounds =
    if !bounds.hasLow || value > bounds.low then
      bounds.copy(low = value, lowInclusive = inclusive, hasLow = true)
    else if value == bounds.low then bounds.copy(lowInclusive = bounds.lowInclusive && inclusive)
    else bounds

  private def lowerHigh(bounds: OrderedBounds, value: Long, inclusive: Boolean): OrderedBounds =
    if !bounds.hasHigh || value < bounds.high then
      bounds.copy(high = value, highInclusive = inclusive, hasHigh = true)
    else if value == bounds.high then
      bounds.copy(highInclusive = bounds.highInclusive && inclusive)
    else bounds

  private def boundsOf(
      op1: TableCompareOp,
      value1: Long,
      op2: TableCompareOp,
      value2: Long,
  ): Option[OrderedBounds] =
    for
      first <- addBound(Unbounded, op1, value1)
      both <- addBound(first, op2, value2)
    yield both

  private def selectLongs(
      values: Array[Long],
      present: Array[Boolean],
      length: Int,
      bounds: OrderedBounds,
      rows: Array[Int],
  ): Int =
    @tailrec def loop(row: Int, count: Int): Int =
      if row >= length then count
      else
        val value = values(row)
        val above =
          !bounds.hasLow ||
            (if bounds.lowInclusive then value >= bounds.low else value > bounds.low)
        val below =
          !bounds.hasHigh ||
            (if bounds.highInclusive then value <= bounds.high else value < bounds.high)
        if present(row) && above && below then
          rows(count) = row
          loop(row + 1, count + 1)
        else loop(row + 1, count)
    loop(0, 0)

  private def selectInts(
      values: Array[Int],
      present: Array[Boolean],
      length: Int,
      bounds: OrderedBounds,
      rows: Array[Int],
  ): Int =
    @tailrec def loop(row: Int, count: Int): Int =
      if row >= length then count
      else
        val value = values(row).toLong
        val above =
          !bounds.hasLow ||
            (if bounds.lowInclusive then value >= bounds.low else value > bounds.low)
        val below =
          !bounds.hasHigh ||
            (if bounds.highInclusive then value <= bounds.high else value < bounds.high)
        if present(row) && above && below then
          rows(count) = row
          loop(row + 1, count + 1)
        else loop(row + 1, count)
    loop(0, 0)

  private[parquet] def selectSingle(
      found: WideColumn,
      op: TableCompareOp,
      literal: Cell,
      rows: Array[Int],
      length: Int,
  ): Option[Int] =
    (found, literal) match
      case (c: WideInt64, Cell.Int64(value)) if c.field.kind == ColumnKind.Int64 =>
        addBound(Unbounded, op, value).map(bounds =>
          selectLongs(c.values, c.present, length, bounds, rows),
        )
      case (c: WideInt32, Cell.Int32(value)) =>
        addBound(Unbounded, op, value.toLong).map(bounds =>
          selectInts(c.values, c.present, length, bounds, rows),
        )
      case (c: WideDate, Cell.Date(value)) =>
        addBound(Unbounded, op, value.toLong).map(bounds =>
          selectInts(c.values, c.present, length, bounds, rows),
        )
      case (c: WideTimestamp, Cell.Timestamp(value)) =>
        addBound(Unbounded, op, value).map(bounds =>
          selectLongs(c.values, c.present, length, bounds, rows),
        )
      case (c: WideTime, Cell.Time(value)) =>
        addBound(Unbounded, op, value).map(bounds =>
          selectLongs(c.values, c.present, length, bounds, rows),
        )
      case _ => None

  private[parquet] def selectRange(
      found: WideColumn,
      op1: TableCompareOp,
      lit1: Cell,
      op2: TableCompareOp,
      lit2: Cell,
      rows: Array[Int],
      length: Int,
  ): Option[Int] =
    (found, lit1, lit2) match
      case (c: WideInt64, Cell.Int64(a), Cell.Int64(b)) if c.field.kind == ColumnKind.Int64 =>
        boundsOf(op1, a, op2, b).map(bounds =>
          selectLongs(c.values, c.present, length, bounds, rows),
        )
      case (c: WideInt32, Cell.Int32(a), Cell.Int32(b)) =>
        boundsOf(op1, a.toLong, op2, b.toLong).map(bounds =>
          selectInts(c.values, c.present, length, bounds, rows),
        )
      case (c: WideDate, Cell.Date(a), Cell.Date(b)) =>
        boundsOf(op1, a.toLong, op2, b.toLong).map(bounds =>
          selectInts(c.values, c.present, length, bounds, rows),
        )
      case (c: WideTimestamp, Cell.Timestamp(a), Cell.Timestamp(b)) =>
        boundsOf(op1, a, op2, b).map(bounds =>
          selectLongs(c.values, c.present, length, bounds, rows),
        )
      case (c: WideTime, Cell.Time(a), Cell.Time(b)) =>
        boundsOf(op1, a, op2, b).map(bounds =>
          selectLongs(c.values, c.present, length, bounds, rows),
        )
      case _ => None
