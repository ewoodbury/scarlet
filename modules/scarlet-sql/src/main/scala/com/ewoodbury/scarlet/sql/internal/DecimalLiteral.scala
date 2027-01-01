package com.ewoodbury.scarlet.sql.internal

import scala.annotation.tailrec

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{ColumnLiteral, Decimal38, DecimalRules, ScarletFailure}

/**
 * A fractional SQL token as a scaled decimal.
 *
 * Scale is the number of digits after the dot. The unscaled value is those digits with the dot
 * removed. Precision is the larger of that scale and the number of significant digits, and a zero
 * uses its scale, so `0.00` is `decimal(2, 2)`. An exponent is refused. At most 18 significant
 * digits stays a scaled long; more, up to 38, is a [[ColumnLiteral.WideDecimal]]. Past 38
 * significant digits or a scale past 38 the token is a double, as DuckDB gives. The sign stays
 * with the caller. `+0.06` arrives as a signed expression around `0.06`.
 */
private[sql] object DecimalLiteral:

  def parse(token: String): ColumnLiteral =
    if token == null || token.isEmpty then throw ScarletFailure.user("a decimal literal is empty")
    if token.indexOf('e') >= 0 || token.indexOf('E') >= 0 then
      throw ScarletFailure.unsupported("a decimal exponent is not supported")
    val dot = token.indexOf('.')
    if dot < 1 || token.indexOf('.', dot + 1) >= 0 then refused(token)
    val whole = token.substring(0, dot)
    val fraction = token.substring(dot + 1)
    if fraction.isEmpty || !digits(whole) || !digits(fraction) then refused(token)
    val scale = fraction.length
    if (
        fraction.forall(ch => ch == '0') && whole.length > DecimalRules.MaxPrecision
        && whole.exists(ch => ch != '0')
      )
    then
      // A whole number SqlParse wrote with a trailing `.0`: an integer a long does not hold.
      val significant = whole.dropWhile(ch => ch == '0')
      if significant.length > Decimal38.MaxPrecision then
        throw ScarletFailure.user(
          s"number literal $token does not fit precision ${Decimal38.MaxPrecision}",
        )
      Decimal38.literal(significant.length, 0, new java.math.BigInteger(significant))
    else
      val significant = (whole + fraction).dropWhile(ch => ch == '0')
      if significant.length > Decimal38.MaxPrecision || scale > Decimal38.MaxPrecision then
        ColumnLiteral.Float64(java.lang.Double.parseDouble(token))
      else
        val precision = if significant.isEmpty then scale else math.max(scale, significant.length)
        if precision < 1 then overflow(DecimalRules.MaxPrecision)
        val value =
          if significant.isEmpty then BigIntegerZero else new java.math.BigInteger(significant)
        if significant.length <= DecimalRules.MaxPrecision && scale <= DecimalRules.MaxPrecision
        then
          val unscaled = value.longValue
          DecimalRules.check(precision, scale)
          if !DecimalRules.fits(unscaled, precision) then overflow(precision)
          ColumnLiteral.Decimal(precision, scale, unscaled)
        else Decimal38.literal(precision, scale, value)

  /**
   * Drops trailing fractional zeros from a decimal literal used as a multiply factor. The value is
   * unchanged; only the declared scale shrinks so an exact product can fit precision 18.
   */
  def trimTrailingZeros(literal: ColumnLiteral): ColumnLiteral = literal match
    case ColumnLiteral.Decimal(_, scale, value) if scale > 0 && value != 0L =>
      @tailrec
      def loop(v: Long, s: Int): (Long, Int) =
        if s > 0 && v % 10L == 0L then loop(v / 10L, s - 1) else (v, s)
      val (keptValue, keptScale) = loop(value, scale)
      if keptScale == scale then literal
      else
        val digits = java.lang.Long.toString(keptValue).length - (if keptValue < 0L then 1 else 0)
        ColumnLiteral.Decimal(math.max(1, math.max(keptScale, digits)), keptScale, keptValue)
    case ColumnLiteral.WideDecimal(_, scale, value) if scale > 0 && value.signum != 0 =>
      @tailrec
      def loop(v: java.math.BigInteger, s: Int): (java.math.BigInteger, Int) =
        if s > 0 && v.remainder(java.math.BigInteger.TEN).signum == 0 then
          loop(v.divide(java.math.BigInteger.TEN), s - 1)
        else (v, s)
      val (keptValue, keptScale) = loop(value, scale)
      if keptScale == scale then literal
      else
        Decimal38.literal(
          math.max(1, math.max(keptScale, keptValue.abs.toString.length)),
          keptScale,
          keptValue,
        )
    case _ => literal

  def negate(literal: ColumnLiteral): ColumnLiteral = literal match
    case ColumnLiteral.Decimal(precision, scale, value) =>
      val negated =
        try Math.negateExact(value)
        catch case _: ArithmeticException => overflow(precision)
      ColumnLiteral.Decimal(precision, scale, negated)
    case ColumnLiteral.WideDecimal(precision, scale, value) =>
      ColumnLiteral.WideDecimal(precision, scale, value.negate)
    case other => throw ScarletFailure.user(s"decimal literal $other")

  private val BigIntegerZero = java.math.BigInteger.ZERO

  private def digits(text: String): Boolean =
    text.nonEmpty && text.forall(ch => ch >= '0' && ch <= '9')

  private def refused(token: String): Nothing =
    throw ScarletFailure.user(s"decimal literal $token")

  private def overflow(precision: Int): Nothing =
    throw ScarletFailure.user(s"decimal value does not fit precision $precision")
