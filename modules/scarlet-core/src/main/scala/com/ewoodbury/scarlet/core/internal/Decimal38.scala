package com.ewoodbury.scarlet.core.internal

import java.math.{BigDecimal, BigInteger}

import com.ewoodbury.scarlet.core.Cell

/**
 * Decimals of 19 through 38 digits.
 *
 * An unscaled value is a signed 128-bit number in two longs: `high * 2^64 + low`, where `low` is
 * unsigned. A value of at most 18 digits is narrow and is always written as one long, so there is
 * one form for each value. A value past 38 digits refuses.
 */
private[scarlet] object Decimal38:

  /** The most digits of a result. An input column has at most [[DecimalRules.MaxPrecision]]. */
  val MaxPrecision: Int = 38

  /** `10^18`, the smallest magnitude that one long does not hold here. */
  val NarrowLimit: Long = DecimalRules.pow10(DecimalRules.MaxPrecision)

  private val powers: Array[BigInteger] =
    Array.tabulate(MaxPrecision + 1)(digits => BigInteger.TEN.pow(digits))
  private val powerHighs: Array[Long] = powers.map(highOf)
  private val powerLows: Array[Long] = powers.map(_.longValue)

  private val LongMin = BigInteger.valueOf(Long.MinValue)
  private val LongMax = BigInteger.valueOf(Long.MaxValue)

  def pow10(digits: Int): BigInteger =
    require(digits >= 0 && digits <= MaxPrecision, s"decimal power $digits")
    powers(digits)

  def highOf(value: BigInteger): Long = value.shiftRight(64).longValue

  /** True when this pair is a value of at most 18 digits. */
  def narrow(high: Long, low: Long): Boolean =
    high == (low >> 63) && low < NarrowLimit && low > -NarrowLimit

  def narrow(value: Long): Boolean = value < NarrowLimit && value > -NarrowLimit

  /** Negative when the left pair is below the right pair. */
  def compare(leftHigh: Long, leftLow: Long, rightHigh: Long, rightLow: Long): Int =
    if leftHigh != rightHigh then java.lang.Long.compare(leftHigh, rightHigh)
    else java.lang.Long.compareUnsigned(leftLow, rightLow)

  /** True when the magnitude has at most `precision` digits. */
  def fits(high: Long, low: Long, precision: Int): Boolean =
    val limitHigh = powerHighs(precision)
    val limitLow = powerLows(precision)
    if high >= 0L then compare(high, low, limitHigh, limitLow) < 0
    else
      // The negation of `10^precision`: its low half is never zero.
      compare(high, low, ~limitHigh, -limitLow) > 0

  /** The high half of `left + right`. Refuses a sum that 128 bits do not hold. */
  def addHigh(leftHigh: Long, leftLow: Long, rightHigh: Long, rightLow: Long): Long =
    val low = leftLow + rightLow
    val carry = if java.lang.Long.compareUnsigned(low, leftLow) < 0 then 1L else 0L
    val high = leftHigh + rightHigh + carry
    if ((leftHigh ^ high) & (rightHigh ^ high)) < 0L then refuse(MaxPrecision) else high

  def big(high: Long, low: Long): BigInteger =
    if high == (low >> 63) then BigInteger.valueOf(low)
    else
      val upper = BigInteger.valueOf(high).shiftLeft(64)
      val lower =
        if low >= 0L then BigInteger.valueOf(low)
        else BigInteger.valueOf(low).add(BigInteger.ONE.shiftLeft(64))
      upper.add(lower)

  /** The closest double, as [[DecimalRules.toDouble]] gives for a narrow value. */
  def toDouble(high: Long, low: Long, scale: Int): Double =
    new BigDecimal(big(high, low), scale).doubleValue

  def refuse(precision: Int): Nothing =
    throw new IllegalArgumentException(s"decimal value does not fit precision $precision")

  def fits(value: BigInteger, precision: Int): Boolean =
    value.abs.compareTo(powers(precision)) < 0

  /** `value`, or a refusal when it needs more than `precision` digits. */
  def checked(value: BigInteger, precision: Int): BigInteger =
    if fits(value, precision) then value else refuse(precision)

  def narrow(value: BigInteger): Boolean = value.bitLength < 64 && narrow(value.longValue)

  /** The cell of one value. A value of at most 18 digits is always a [[Cell.Decimal]]. */
  def cell(precision: Int, scale: Int, value: BigInteger): Cell =
    val _ = checked(value, precision)
    if narrow(value) then Cell.Decimal(precision, scale, value.longValue)
    else Cell.WideDecimal(precision, scale, value)

  def cell(precision: Int, scale: Int, high: Long, low: Long): Cell =
    if narrow(high, low) then Cell.Decimal(precision, scale, low)
    else cell(precision, scale, big(high, low))

  /** The cell of a total that one long holds, which may have 19 digits. */
  def cell(precision: Int, scale: Int, value: Long): Cell =
    cell(precision, scale, value >> 63, value)

  /** The value and the scale of a decimal cell, and None for any other cell. */
  def decimalOf(cell: Cell): Option[BigDecimal] = cell match
    case Cell.Decimal(_, scale, value) => Some(BigDecimal.valueOf(value, scale))
    case Cell.WideDecimal(_, scale, value) => Some(new BigDecimal(value, scale))
    case _ => None

  /** Negative when the decimal cell `left` is below the decimal cell `right`. */
  def compareCells(left: Cell, right: Cell): Int = (left, right) match
    case (Cell.Decimal(_, leftScale, a), Cell.Decimal(_, rightScale, b)) =>
      DecimalRules.compare(a, leftScale, b, rightScale)
    case _ => valueOf(left).compareTo(valueOf(right))

  /** The exact sum of two decimal cells of one scale. */
  def addCells(left: Cell, right: Cell): Cell =
    val total = valueOf(left).add(valueOf(right))
    cell(MaxPrecision, total.scale, total.unscaledValue)

  private def valueOf(cell: Cell): BigDecimal =
    decimalOf(cell).getOrElse(throw new IllegalArgumentException(s"$cell is not a decimal"))

  /** The literal of one value, in the same two forms as [[cell]]. */
  def literal(precision: Int, scale: Int, value: BigInteger): ColumnLiteral =
    val _ = checked(value, precision)
    if narrow(value) then ColumnLiteral.Decimal(precision, scale, value.longValue)
    else ColumnLiteral.WideDecimal(precision, scale, value)

  /**
   * A map or set key: equal values of any precision and scale share it. A value whose digits fit
   * one long without its trailing zeros has the key [[DecimalRules.keyCell]] gives it.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  def keyCell(value: BigInteger, scale: Int): Cell =
    var stripped = value
    var remaining = scale
    var more = value.signum != 0
    while remaining > 0 && more do
      val parts = stripped.divideAndRemainder(BigInteger.TEN)
      if parts(1).signum == 0 then
        stripped = parts(0)
        remaining -= 1
      else more = false
    if narrow(stripped) then DecimalRules.keyCell(stripped.longValue, remaining)
    else Cell.WideDecimal(MaxPrecision, remaining, stripped)

  /** `value` at a larger scale. */
  def rescale(value: BigInteger, gap: Int): BigInteger =
    if gap == 0 then value else value.multiply(pow10(gap))

  /** Negative when `left` is below `right` after the scales are aligned. */
  def compare(left: BigInteger, leftScale: Int, right: BigInteger, rightScale: Int): Int =
    val scale = math.max(leftScale, rightScale)
    rescale(left, scale - leftScale).compareTo(rescale(right, scale - rightScale))

  /** `value` as a long, or None when a long does not hold it. */
  def asLong(value: BigInteger): Option[Long] =
    if value.compareTo(LongMin) >= 0 && value.compareTo(LongMax) <= 0 then Some(value.longValue)
    else None
