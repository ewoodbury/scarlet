package com.ewoodbury.scarlet.columnar.internal

import java.math.{BigDecimal, MathContext, RoundingMode}

import com.ewoodbury.scarlet.core.internal.DecimalRules

/**
 * One division of an exact decimal sum by a count.
 *
 * The double is the closest one to the exact quotient. Casting the sum to double first, then
 * dividing by the count, rounds a second time and can move the last digit.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[columnar] object DecimalMean:

  /** Forty significant digits, then the closest double. Enough to round a binary64 quotient. */
  private val places = new MathContext(40, RoundingMode.HALF_EVEN)

  /** A double holds every integer up to this one. */
  private val Exact = 1L << 53

  def column(left: Column, right: Column, length: Int): Column =
    val out = new Array[Double](length)
    val live = new Array[Boolean](length)
    (left, right) match
      case (sums: DecimalColumn, counts: Int64Column) => longs(sums, counts, out, live, length)
      case _ =>
        var row = 0
        while row < length do
          exactAt(left, right, row, out, live)
          row += 1
    Float64Column.of(out, Validity.packed(live), length)

  /**
   * Most sums and counts are small enough that a double holds them exactly, and then one division
   * of two doubles gives the closest double to the quotient. It is a hundred times as fast.
   */
  private def longs(
      sums: DecimalColumn,
      counts: Int64Column,
      out: Array[Double],
      live: Array[Boolean],
      length: Int,
  ): Unit =
    val lows = sums.lows
    val many = counts.values
    // Above the largest count, or with more digits after the point, `count * unit` is inexact.
    val unit = if sums.scale > 15 then 0L else DecimalRules.pow10(sums.scale)
    val most = if unit == 0L then 0L else Exact / unit
    var row = 0
    while row < length do
      val low = lows(row)
      val count = many(row)
      if count > 0L && count <= most && low <= Exact && low >= -Exact &&
        sums.highAt(row) == (low >> 63)
      then
        if sums.isValid(row) && counts.isValid(row) then
          out(row) = low.toDouble / (count * unit).toDouble
          live(row) = true
      else exactAt(sums, counts, row, out, live)
      row += 1

  private def exactAt(
      left: Column,
      right: Column,
      row: Int,
      out: Array[Double],
      live: Array[Boolean],
  ): Unit =
    decimalAt(left, row).foreach { sum =>
      countAt(right, row).foreach { count =>
        out(row) = quotient(sum, count)
        live(row) = true
      }
    }

  /** The closest double to `sum / count`. A present zero count is refused. */
  def quotient(sum: BigDecimal, count: BigDecimal): Double =
    if count.signum == 0 then throw new IllegalArgumentException("divide by zero")
    sum.divide(count, places).doubleValue()

  private def decimalAt(column: Column, row: Int): Option[BigDecimal] =
    if !column.isValid(row) then None
    else
      column match
        case decimal: DecimalColumn => Some(new BigDecimal(decimal.bigAt(row), decimal.scale))
        case other =>
          throw new IllegalArgumentException(
            s"a decimal average needs a decimal sum, found ${other.logicalType}",
          )

  private def countAt(column: Column, row: Int): Option[BigDecimal] =
    if !column.isValid(row) then None
    else
      column match
        case longs: Int64Column => Some(BigDecimal.valueOf(longs.values(row)))
        case ints: Int32Column => Some(BigDecimal.valueOf(ints.values(row).toLong))
        case other =>
          throw new IllegalArgumentException(
            s"a decimal average needs an integer count, found ${other.logicalType}",
          )
