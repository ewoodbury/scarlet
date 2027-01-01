package com.ewoodbury.scarlet.columnar.internal

import java.math.{BigDecimal, MathContext, RoundingMode}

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

  def column(left: Column, right: Column, length: Int): Column =
    val out = new Array[Double](length)
    val live = new Array[Boolean](length)
    var row = 0
    while row < length do
      decimalAt(left, row).foreach { sum =>
        countAt(right, row).foreach { count =>
          out(row) = quotient(sum, count)
          live(row) = true
        }
      }
      row += 1
    Float64Column.of(out, Validity.packed(live), length)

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
