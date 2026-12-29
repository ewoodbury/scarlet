package com.ewoodbury.scarlet.columnar.internal

/**
 * DuckDB float text: shortest digits, plain notation for a decimal exponent in -4..15, scientific
 * otherwise. NaN, infinities, and negative zero follow DuckDB. The digits are computed from the
 * value's exact decimal expansion, never from `Float`/`Double.toString`, whose output varies by
 * JDK version.
 */
private[scarlet] object FloatText:

  def float(value: Float): String =
    if value.isNaN then "nan"
    else if value.isInfinite then if value < 0 then "-inf" else "inf"
    else if value == 0.0f then
      if java.lang.Float.floatToRawIntBits(value) < 0 then "-0.0" else "0.0"
    else shortestText(value.toDouble, isFloat = true)

  def double(value: Double): String =
    if value.isNaN then "nan"
    else if value.isInfinite then if value < 0 then "-inf" else "inf"
    else if value == 0.0 then
      if java.lang.Double.doubleToRawLongBits(value) < 0 then "-0.0" else "0.0"
    else shortestText(value, isFloat = false)

  private def format(sign: String, digits: String, exponent: Int): String =
    if exponent >= -4 && exponent <= 15 then
      if exponent >= 0 then
        val intLen = exponent + 1
        if digits.length > intLen then
          sign + digits.substring(0, intLen) + "." + digits.substring(intLen)
        else sign + digits.padTo(intLen, '0') + ".0"
      else sign + "0." + ("0" * (-exponent - 1)) + digits
    else
      val mantissa =
        if digits.length == 1 then digits else digits.head.toString + "." + digits.tail
      val expSign = if exponent < 0 then "-" else "+"
      val magnitude = math.abs(exponent)
      val expDigits = if magnitude < 10 then "0" + magnitude.toString else magnitude.toString
      s"$sign${mantissa}e$expSign$expDigits"

  /**
   * The shortest digits that parse back to `value`, from its exact decimal expansion. At each
   * digit count the nearer candidate (round down, or up when the next digit is at least 5) is
   * tried first, then the farther one; the first that round-trips wins.
   */
  private def shortestText(value: Double, isFloat: Boolean): String =
    val sign = if value < 0 then "-" else ""
    val plain = new java.math.BigDecimal(value).abs.toPlainString
    val dot = plain.indexOf('.')
    val intPart = if dot < 0 then plain else plain.substring(0, dot)
    val fracPart = if dot < 0 then "" else plain.substring(dot + 1)
    val combined = intPart + fracPart
    val firstNz = combined.indexWhere(_ != '0')
    val sig = combined.substring(firstNz)
    val exp0 = (intPart.length - 1) - firstNz
    val maxDigits = if isFloat then 9 else 17
    def search(n: Int): Option[String] =
      if n > maxDigits then None
      else
        val kept = sig.take(n).padTo(n, '0')
        val rest = if sig.length > n then sig.substring(n) else ""
        // The nearer candidate rounds up only when the remainder is past the halfway point;
        // an exact tie rounds to the even last digit.
        val roundUp =
          if rest.isEmpty || rest.charAt(0) < '5' then false
          else if rest.charAt(0) > '5' || rest.substring(1).exists(_ != '0') then true
          else (kept.charAt(kept.length - 1) - '0') % 2 == 1
        val nearer = if roundUp then bump(kept) else kept
        val farther = if roundUp then kept else bump(kept)
        Seq(nearer, farther).distinct
          .flatMap { candidate =>
            val (digits, exp) =
              if candidate.length > n then (candidate.dropRight(1), exp0 + 1)
              else (candidate, exp0)
            val text = format(sign, digits, exp)
            Option.when(roundTrips(text, value, isFloat))(text)
          }
          .headOption
          .orElse(search(n + 1))
    search(1).getOrElse(format(sign, sig, exp0))

  private def roundTrips(text: String, value: Double, isFloat: Boolean): Boolean =
    if isFloat then java.lang.Float.parseFloat(text).toDouble == value
    else java.lang.Double.parseDouble(text) == value

  private def bump(digits: String): String =
    def bumpAt(i: Int): String =
      if i < 0 then "1" + digits
      else if digits.charAt(i) == '9' then bumpAt(i - 1)
      else digits.substring(0, i) + (digits.charAt(i) + 1).toChar + digits.substring(i + 1)
    bumpAt(digits.length - 1)
