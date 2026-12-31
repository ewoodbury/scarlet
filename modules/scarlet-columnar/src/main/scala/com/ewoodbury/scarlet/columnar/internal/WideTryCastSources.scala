package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.internal.*

/**
 * Typed per-row conversions for [[WideTryCast]]: each writes the result for one row and returns
 * whether the row is present. Rounding and decimal scaling live here, shared by every source.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object WideTryCastSources:

  def intFromInt64(values: Int64Column, row: Int, out: Array[Int]): Boolean =
    if (values.values(row) >= Int.MinValue && values.values(row) <= Int.MaxValue) then
      out(row) = values.values(row).toInt
      true
    else false

  def intFromFloat32(values: Float32Column, row: Int, out: Array[Int]): Boolean =
    try
      out(row) = roundedInt(values.values(row).toDouble)
      true
    catch case _: IllegalArgumentException | _: ArithmeticException => false

  def intFromFloat64(values: Float64Column, row: Int, out: Array[Int]): Boolean =
    try
      out(row) = roundedInt(values.values(row))
      true
    catch case _: IllegalArgumentException | _: ArithmeticException => false

  def intFromDecimal(values: DecimalColumn, row: Int, out: Array[Int]): Boolean =
    try
      out(row) = roundedInt(
        new java.math.BigDecimal(
          java.math.BigInteger.valueOf(values.values(row)),
          values.scale,
        ),
      )
      true
    catch case _: IllegalArgumentException | _: ArithmeticException => false

  def longFromFloat32(values: Float32Column, row: Int, out: Array[Long]): Boolean =
    try
      out(row) = roundedLong(values.values(row).toDouble)
      true
    catch case _: IllegalArgumentException | _: ArithmeticException => false

  def longFromFloat64(values: Float64Column, row: Int, out: Array[Long]): Boolean =
    try
      out(row) = roundedLong(values.values(row))
      true
    catch case _: IllegalArgumentException | _: ArithmeticException => false

  def longFromDecimal(values: DecimalColumn, row: Int, out: Array[Long]): Boolean =
    try
      out(row) = roundedLong(
        new java.math.BigDecimal(
          java.math.BigInteger.valueOf(values.values(row)),
          values.scale,
        ),
      )
      true
    catch case _: IllegalArgumentException | _: ArithmeticException => false

  def decimalFromInt32(
      values: Int32Column,
      row: Int,
      precision: Int,
      scale: Int,
      out: Array[Long],
  ): Boolean =
    try
      out(row) = DecimalRules.fromLong(values.values(row).toLong, precision, scale)
      true
    catch case _: IllegalArgumentException | _: ArithmeticException => false

  def decimalFromInt64(
      values: Int64Column,
      row: Int,
      precision: Int,
      scale: Int,
      out: Array[Long],
  ): Boolean =
    try
      out(row) = DecimalRules.fromLong(values.values(row), precision, scale)
      true
    catch case _: IllegalArgumentException | _: ArithmeticException => false

  def decimalFromFloat32(
      values: Float32Column,
      row: Int,
      precision: Int,
      scale: Int,
      out: Array[Long],
  ): Boolean =
    try
      out(row) = scaledDouble(values.values(row).toDouble, precision, scale)
      true
    catch case _: IllegalArgumentException | _: ArithmeticException => false

  def decimalFromFloat64(
      values: Float64Column,
      row: Int,
      precision: Int,
      scale: Int,
      out: Array[Long],
  ): Boolean =
    try
      out(row) = scaledDouble(values.values(row), precision, scale)
      true
    catch case _: IllegalArgumentException | _: ArithmeticException => false

  def decimalFromDecimal(
      values: DecimalColumn,
      row: Int,
      precision: Int,
      scale: Int,
      out: Array[Long],
  ): Boolean =
    try
      out(row) = scaled(
        new java.math.BigDecimal(
          java.math.BigInteger.valueOf(values.values(row)),
          values.scale,
        ),
        precision,
        scale,
      )
      true
    catch case _: IllegalArgumentException | _: ArithmeticException => false

  def floatFromDecimal(values: DecimalColumn, row: Int, out: Array[Float]): Boolean =
    try
      out(row) = DecimalRules.toDouble(values.values(row), values.scale).toFloat
      true
    catch case _: IllegalArgumentException | _: ArithmeticException => false

  def doubleFromDecimal(values: DecimalColumn, row: Int, out: Array[Double]): Boolean =
    try
      out(row) = DecimalRules.toDouble(values.values(row), values.scale)
      true
    catch case _: IllegalArgumentException | _: ArithmeticException => false

  def timestampFromDate(values: DateColumn, row: Int, out: Array[Long]): Boolean =
    val days = values.values(row).toLong
    if (days >= MinSafeDays && days <= MaxSafeDays) then
      out(row) = days * MicrosPerDay
      true
    else false

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  def textFromTimestamp(values: TimestampColumn, row: Int, out: Array[String]): Unit =
    DateRule.microsText(values.values(row)) match
      case None => ()
      case Some(text) =>
        val spaced = text.replace("T", " ")
        val dot = spaced.indexOf('.')
        if dot < 0 then out(row) = spaced
        else
          var end = spaced.length
          while end > dot + 1 && spaced.charAt(end - 1) == '0' do end -= 1
          if end == dot then out(row) = spaced.substring(0, dot)
          else out(row) = spaced.substring(0, end)

  def roundedInt(value: Double): Int =
    new java.math.BigDecimal(value).setScale(0, java.math.RoundingMode.HALF_EVEN).intValueExact()

  def roundedInt(value: java.math.BigDecimal): Int =
    value.setScale(0, java.math.RoundingMode.HALF_EVEN).intValueExact()

  def roundedLong(value: Double): Long =
    new java.math.BigDecimal(value)
      .setScale(0, java.math.RoundingMode.HALF_EVEN)
      .longValueExact()

  def roundedLong(value: java.math.BigDecimal): Long =
    value.setScale(0, java.math.RoundingMode.HALF_EVEN).longValueExact()

  def scaledDouble(value: Double, precision: Int, scale: Int): Long =
    if (java.lang.Double.isNaN(value) || java.lang.Double.isInfinite(value)) then
      throw ScarletFailure.user(s"$value does not fit in a DECIMAL($precision, $scale)")
    else scaled(new java.math.BigDecimal(value), precision, scale)

  def scaled(exact: java.math.BigDecimal, precision: Int, scale: Int): Long =
    val unscaled =
      exact.setScale(scale, java.math.RoundingMode.HALF_UP).unscaledValue.longValueExact()
    if (DecimalRules.fits(unscaled, precision)) then unscaled
    else throw ScarletFailure.user(s"$exact does not fit in a DECIMAL($precision, $scale)")

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  def presence(column: Column, length: Int): Array[Boolean] =
    val bits = new Array[Boolean](length)
    var row = 0
    while (row < length) {
      bits(row) = column.isValid(row)
      row += 1
    }
    bits

  def floatOf(text: String): Float =
    try floatTextOf(text).toFloat
    catch case _: NumberFormatException => throw ScarletFailure.user(s"$text is not a number")

  def doubleOf(text: String): Double =
    try floatTextOf(text)
    catch case _: NumberFormatException => throw ScarletFailure.user(s"$text is not a number")

  def floatTextOf(text: String): Double =
    val body = trimmed(text)
    if body.isEmpty then throw ScarletFailure.user(s"$text is not a number")
    else
      named(body).getOrElse(
        java.lang.Double.parseDouble(WideNumberText.dropUnderscores(body)),
      )

  /** The value of a word for infinity or NaN, in any case. */
  def named(body: String): Option[Double] =
    body.toLowerCase(java.util.Locale.ROOT) match
      case "inf" | "+inf" | "infinity" | "+infinity" => Some(Double.PositiveInfinity)
      case "-inf" | "-infinity" => Some(Double.NegativeInfinity)
      case "nan" => Some(Double.NaN)
      case _ => None

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  def trimmed(text: String): String =
    var start = 0
    var end = text.length
    while start < end && Character.isWhitespace(text.charAt(start)) do start += 1
    while end > start && Character.isWhitespace(text.charAt(end - 1)) do end -= 1
    if start == 0 && end == text.length then text else text.substring(start, end)

  def intOf(text: String): Int =
    try whole(text).intValueExact()
    catch
      case _: ArithmeticException =>
        throw ScarletFailure.user(s"$text does not fit in an INT32")

  def longOf(text: String): Long =
    try whole(text).longValueExact()
    catch
      case _: ArithmeticException =>
        throw ScarletFailure.user(s"$text does not fit in an INT64")

  def whole(text: String): java.math.BigDecimal =
    val body = trimmed(text)
    if body.isEmpty then throw ScarletFailure.user(s"$text is not a number")
    WideNumberText
      .wholeOf(body)
      .getOrElse(throw ScarletFailure.user(s"$text is not a number"))

  private[scarlet] val MicrosPerDay = 86_400_000_000L

  // Long range divided by MicrosPerDay, kept one day inside so the product never overflows.
  private[scarlet] val MinSafeDays = -106751990L
  private[scarlet] val MaxSafeDays = 106751990L
