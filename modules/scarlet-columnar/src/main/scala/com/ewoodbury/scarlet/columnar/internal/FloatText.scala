package com.ewoodbury.scarlet.columnar.internal

/**
 * DuckDB float text: shortest digits, plain notation for a decimal exponent in -4..15, scientific
 * otherwise. NaN, infinities, and negative zero follow DuckDB.
 */
private[scarlet] object FloatText:

  def float(value: Float): String =
    if value.isNaN then "nan"
    else if value.isInfinite then if value < 0 then "-inf" else "inf"
    else if value != 0.0f && math.abs(value) < java.lang.Float.MIN_NORMAL then
      subnormalText(value.toDouble, isFloat = true)
    else duckText(value.toString)

  def double(value: Double): String =
    if value.isNaN then "nan"
    else if value.isInfinite then if value < 0 then "-inf" else "inf"
    else if value != 0.0 && math.abs(value) < java.lang.Double.MIN_NORMAL then
      subnormalText(value, isFloat = false)
    else duckText(value.toString)

  private def duckText(javaText: String): String =
    val (sign, digits, exponent) = javaDigits(javaText)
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
   * Shortest digits and the power of ten of the first significant digit, from `Float` or `Double`
   * `toString`: `1.23E-5` gives `("123", -5)`, `0.001` gives `("1", -3)`.
   */
  private def javaDigits(text: String): (String, String, Int) =
    val (sign, rest) = if text.startsWith("-") then ("-", text.drop(1)) else ("", text)
    val digitsOf = (raw: String) => raw.reverse.dropWhile(_ == '0').reverse
    if rest.contains('E') then
      val Array(mantissa, expText) = rest.split('E')
      (sign, digitsOf(mantissa.replace(".", "")), expText.toInt)
    else
      val dot = rest.indexOf('.')
      val intPart = if dot < 0 then rest else rest.substring(0, dot)
      val fracPart = if dot < 0 then "" else rest.substring(dot + 1)
      val combined = intPart + fracPart
      val first = combined.indexWhere(_ != '0')
      if first < 0 then (sign, "0", 0)
      else (sign, digitsOf(combined.substring(first)), (intPart.length - 1) - first)

  /**
   * A subnormal's exact decimal expansion is finite, so round it to the shortest digit count that
   * parses back to the value, preferring the nearer candidate. `Float` and `Double` `toString`
   * give a longer form here (`4.9E-324`, `1.4E-45`); DuckDB gives `5e-324`, `1e-45`.
   */
  private def subnormalText(value: Double, isFloat: Boolean): String =
    val sign = if value < 0 then "-" else ""
    val frac = new java.math.BigDecimal(value).abs.toPlainString.substring(2)
    val firstNz = frac.indexWhere(_ != '0')
    val sig = frac.substring(firstNz)
    val exp0 = -(firstNz + 1)
    val maxDigits = if isFloat then 9 else 17
    def search(n: Int): Option[String] =
      if n > maxDigits then None
      else
        val kept = sig.take(n).padTo(n, '0')
        val next = if sig.length > n then sig.charAt(n) else '0'
        val up = if next >= '5' then bump(kept) else kept
        val down = if next >= '5' then kept else bump(kept)
        Seq(up, down).distinct
          .flatMap { candidate =>
            val (digits, exp) =
              if candidate.length > n then (candidate.dropRight(1), exp0 + 1)
              else (candidate, exp0)
            val text = scientific(sign, digits, exp)
            Option.when(roundTrips(text, value, isFloat))(text)
          }
          .headOption
          .orElse(search(n + 1))
    search(1).getOrElse(duckText(value.toString))

  private def roundTrips(text: String, value: Double, isFloat: Boolean): Boolean =
    if isFloat then java.lang.Float.parseFloat(text).toDouble == value
    else java.lang.Double.parseDouble(text) == value

  private def bump(digits: String): String =
    def bumpAt(i: Int): String =
      if i < 0 then "1" + digits
      else if digits.charAt(i) == '9' then bumpAt(i - 1)
      else digits.substring(0, i) + (digits.charAt(i) + 1).toChar + digits.substring(i + 1)
    bumpAt(digits.length - 1)

  private def scientific(sign: String, digits: String, exponent: Int): String =
    val mantissa = if digits.length == 1 then digits else digits.head.toString + "." + digits.tail
    val expSign = if exponent < 0 then "-" else "+"
    val magnitude = math.abs(exponent)
    val expDigits = if magnitude < 10 then "0" + magnitude.toString else magnitude.toString
    s"$sign${mantissa}e$expSign$expDigits"
