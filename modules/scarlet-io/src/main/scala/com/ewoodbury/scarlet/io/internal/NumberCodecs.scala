package com.ewoodbury.scarlet.io.internal

import java.nio.charset.StandardCharsets

import com.ewoodbury.scarlet.core.internal.DecimalRules

/**
 * Strict numeric codecs shared by the CSV and NDJSON readers and writers. Parsing refuses what a
 * strict grammar refuses: no trailing text, no `+` where the format does not allow one, no leading
 * zeros the grammar forbids, and no value that does not fit the target. The short reason goes into
 * the exception; the reader wraps it with the line and the column name.
 */
// The scanners below are index loops over a span; the positions are the loop state (the same
// shape [[com.ewoodbury.scarlet.core.internal.DecimalRules]] uses).
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[io] object NumberCodecs:

  /** A strict CSV/NDJSON number shape: sign, digits, optional fraction, optional exponent. */
  def numberShape(bytes: Array[Byte], from: Int, until: Int): Boolean =
    var index = from
    var digits = 0
    if index < until && (bytes(index) == '+' || bytes(index) == '-') then index += 1
    while index < until && isDigit(bytes(index)) do
      index += 1
      digits += 1
    if index < until && bytes(index) == '.' then
      index += 1
      while index < until && isDigit(bytes(index)) do
        index += 1
        digits += 1
    if digits == 0 then false
    else if index < until && (bytes(index) == 'e' || bytes(index) == 'E') then
      index += 1
      if index < until && (bytes(index) == '+' || bytes(index) == '-') then index += 1
      var exponent = 0
      while index < until && isDigit(bytes(index)) do
        index += 1
        exponent += 1
      exponent > 0 && index == until
    else index == until

  /** The strict JSON number shape: no `+`, no leading zeros, digits required on both sides. */
  def jsonNumberShape(line: String, from: Int, until: Int): Boolean =
    var index = from
    if index < until && line.charAt(index) == '-' then index += 1
    if index >= until || !isDigit(line.charAt(index)) then false
    else if index + 1 < until && line.charAt(index) == '0' && isDigit(line.charAt(index + 1))
    then false
    else
      var digits = 0
      while index < until && isDigit(line.charAt(index)) do
        index += 1
        digits += 1
      if index < until && line.charAt(index) == '.' then
        index += 1
        var fraction = 0
        while index < until && isDigit(line.charAt(index)) do
          index += 1
          fraction += 1
        if fraction == 0 then false
        else if index < until && (line.charAt(index) == 'e' || line.charAt(index) == 'E') then
          index += 1
          if index < until && (line.charAt(index) == '+' || line.charAt(index) == '-') then
            index += 1
          var exponent = 0
          while index < until && isDigit(line.charAt(index)) do
            index += 1
            exponent += 1
          exponent > 0 && index == until
        else index == until
      else if index < until && (line.charAt(index) == 'e' || line.charAt(index) == 'E') then
        index += 1
        if index < until && (line.charAt(index) == '+' || line.charAt(index) == '-') then
          index += 1
        var exponent = 0
        while index < until && isDigit(line.charAt(index)) do
          index += 1
          exponent += 1
        exponent > 0 && index == until
      else index == until && digits > 0

  def isDigit(byte: Byte): Boolean = byte >= '0' && byte <= '9'

  def isDigit(char: Char): Boolean = char >= '0' && char <= '9'

  /** Parses an `Int32` from a byte span. `-` is the only sign; whitespace and `+` are refused. */
  def int32(bytes: Array[Byte], from: Int, until: Int): Int =
    val value = signed(i => bytes(i) & 0xff, from, until, 19)
    if value < Int.MinValue.toLong || value > Int.MaxValue.toLong then
      throw new IllegalArgumentException("outside the Int32 range")
    value.toInt

  /** Parses an `Int64` from a byte span. `-` is the only sign; whitespace and `+` are refused. */
  def int64(bytes: Array[Byte], from: Int, until: Int): Long =
    signed(i => bytes(i) & 0xff, from, until, 19)

  private def signed(
      at: Int => Int,
      from: Int,
      until: Int,
      maxDigits: Int,
  ): Long =
    var index = from
    var negative = false
    if index < until && at(index) == '-' then
      negative = true
      index += 1
    if index == until then throw new IllegalArgumentException("no digits")
    if until - index > maxDigits then throw new IllegalArgumentException("too many digits")
    var value = 0L
    while index < until do
      val code = at(index)
      if code < '0' || code > '9' then throw new IllegalArgumentException("not a decimal digit")
      val digit = code - '0'
      if negative then
        // Negatives accumulate toward Long.MinValue, whose absolute value is not a Long.
        if value < (Long.MinValue + digit) / 10 then
          throw new IllegalArgumentException("outside the Int64 range")
        value = value * 10 - digit
      else
        if value > (Long.MaxValue - digit) / 10 then
          throw new IllegalArgumentException("outside the Int64 range")
        value = value * 10 + digit
      index += 1
    value

  /**
   * Parses a decimal from a byte span for the given scale. The fraction may be shorter than the
   * scale (zero-padded on the right) but never longer; the result must fit the precision.
   */
  def decimal(bytes: Array[Byte], from: Int, until: Int, precision: Int, scale: Int): Long =
    decimalSpan(i => bytes(i) & 0xff, from, until, precision, scale)

  private def decimalSpan(
      at: Int => Int,
      from: Int,
      until: Int,
      precision: Int,
      scale: Int,
  ): Long =
    DecimalRules.checkInput(precision, scale)
    var index = from
    var negative = false
    if index < until && at(index) == '-' then
      negative = true
      index += 1
    var whole = 0L
    var wholeDigits = 0
    try
      while index < until && at(index) >= '0' && at(index) <= '9' do
        whole = Math.multiplyExact(whole, 10L) + (at(index) - '0')
        wholeDigits += 1
        index += 1
      if wholeDigits == 0 then throw new IllegalArgumentException("no integer digits")
      var value = Math.multiplyExact(whole, DecimalRules.pow10(scale))
      if index < until && at(index) == '.' then
        index += 1
        var fraction = 0L
        var fractionDigits = 0
        while index < until && at(index) >= '0' && at(index) <= '9' do
          if fractionDigits < scale then
            fraction = fraction * 10 + (at(index) - '0')
            fractionDigits += 1
          else throw new IllegalArgumentException(s"more than $scale fractional digits")
          index += 1
        while fractionDigits < scale do
          fraction *= 10
          fractionDigits += 1
        value = Math.addExact(value, fraction)
      if index != until then throw new IllegalArgumentException("trailing text")
      if !DecimalRules.fits(value, precision) then
        throw new IllegalArgumentException(s"does not fit precision $precision")
      if negative then -value else value
    catch
      case _: ArithmeticException =>
        throw new IllegalArgumentException("does not fit precision " + precision)

  /** Parses a `Float64` after [[numberShape]] accepted the span. */
  def double(bytes: Array[Byte], from: Int, until: Int): Double =
    val bits = directDoubleBytes(bytes, from, until)
    if bits == NoDirect then
      // The `String` constructor takes a length, not an end index; callers pass `from = 0`, so
      // the two agreed until a span with a nonzero start was parsed.
      java.lang.Double.parseDouble(new String(bytes, from, until - from, StandardCharsets.UTF_8))
    else java.lang.Double.longBitsToDouble(bits)

  /** Parses a `Float32` after [[numberShape]] accepted the span. */
  def float(bytes: Array[Byte], from: Int, until: Int): Float =
    val bits = directDoubleBytes(bytes, from, until)
    if bits == NoDirect then
      java.lang.Float.parseFloat(new String(bytes, from, until - from, StandardCharsets.UTF_8))
    else java.lang.Double.longBitsToDouble(bits).toFloat

  /** The char-span variants the NDJSON reader uses; the grammar is the same as the byte spans. */
  def int32(line: String, from: Int, until: Int): Int =
    val value = signed(line.charAt, from, until, 19)
    if value < Int.MinValue.toLong || value > Int.MaxValue.toLong then
      throw new IllegalArgumentException("outside the Int32 range")
    value.toInt

  def int64(line: String, from: Int, until: Int): Long =
    signed(line.charAt, from, until, 19)

  def decimal(
      line: String,
      from: Int,
      until: Int,
      precision: Int,
      scale: Int,
  ): Long =
    decimalSpan(line.charAt, from, until, precision, scale)

  /** Parses a `Float64` from a char span after [[jsonNumberShape]] accepted it. */
  def double(line: String, from: Int, until: Int): Double =
    val bits = directDoubleChars(line, from, until)
    if bits == NoDirect then java.lang.Double.parseDouble(line.substring(from, until))
    else java.lang.Double.longBitsToDouble(bits)

  /** Parses a `Float32` from a char span after [[jsonNumberShape]] accepted it. */
  def float(line: String, from: Int, until: Int): Float =
    val bits = directDoubleChars(line, from, until)
    if bits == NoDirect then java.lang.Float.parseFloat(line.substring(from, until))
    else java.lang.Double.longBitsToDouble(bits).toFloat

  /**
   * The exact value of a plain decimal span, without building a `String`: the digit run becomes
   * one `Long` mantissa, scaled by a power of ten. A single multiply or divide by an exact power
   * of ten (every `10^k` for `k <= 22` is exactly representable) is correctly rounded, so the
   * result matches `parseDouble` bit for bit; converting that `Double` to `Float` is safe by the
   * Burger-Dersch bound (`53 >= 2 * 24 + 2`). Anything else — whitespace, `NaN`, infinities, hex
   * floats, suffixes, a mantissa past `2^53`, or an exponent past 22 — returns [[NoDirect]] and
   * the caller falls back to the string parse, keeping results and errors identical. The byte and
   * char scanners differ only in how they read a character; the mantissa and scaling arithmetic is
   * shared, so neither scanner takes a closure or allocates per field.
   */
  private val NoDirect: Long = java.lang.Double.doubleToLongBits(java.lang.Double.NaN)

  private def directDoubleBytes(bytes: Array[Byte], from: Int, until: Int): Long =
    var index = from
    var negative = false
    if index < until then
      val code = bytes(index) & 0xff
      if code == '+' || code == '-' then
        negative = code == '-'
        index += 1
    var mantissa = 0L
    var digits = 0
    while index < until && isDigit(bytes(index)) do
      val next = accumulateMantissa(mantissa, (bytes(index) & 0xff) - '0')
      if next == -1L then return NoDirect
      mantissa = next
      digits += 1
      index += 1
    var exponent = 0
    if index < until && (bytes(index) & 0xff) == '.' then
      index += 1
      while index < until && isDigit(bytes(index)) do
        val next = accumulateMantissa(mantissa, (bytes(index) & 0xff) - '0')
        if next == -1L then return NoDirect
        mantissa = next
        digits += 1
        exponent -= 1
        index += 1
    if digits == 0 then return NoDirect
    if index < until && ((bytes(index) & 0xff) == 'e' || (bytes(index) & 0xff) == 'E') then
      index += 1
      var exponentNegative = false
      if index < until && ((bytes(index) & 0xff) == '+' || (bytes(index) & 0xff) == '-') then
        exponentNegative = (bytes(index) & 0xff) == '-'
        index += 1
      var written = 0
      var exponentDigits = 0
      while index < until && isDigit(bytes(index)) do
        if written > 1000 then return NoDirect
        written = written * 10 + ((bytes(index) & 0xff) - '0')
        exponentDigits += 1
        index += 1
      if exponentDigits == 0 then return NoDirect
      exponent += (if exponentNegative then -written else written)
    if index != until then return NoDirect
    finishDirect(mantissa, exponent, negative)

  private def directDoubleChars(line: String, from: Int, until: Int): Long =
    var index = from
    var negative = false
    if index < until then
      val code = line.charAt(index)
      if code == '+' || code == '-' then
        negative = code == '-'
        index += 1
    var mantissa = 0L
    var digits = 0
    while index < until && isDigit(line.charAt(index)) do
      val next = accumulateMantissa(mantissa, line.charAt(index) - '0')
      if next == -1L then return NoDirect
      mantissa = next
      digits += 1
      index += 1
    var exponent = 0
    if index < until && line.charAt(index) == '.' then
      index += 1
      while index < until && isDigit(line.charAt(index)) do
        val next = accumulateMantissa(mantissa, line.charAt(index) - '0')
        if next == -1L then return NoDirect
        mantissa = next
        digits += 1
        exponent -= 1
        index += 1
    if digits == 0 then return NoDirect
    if index < until && (line.charAt(index) == 'e' || line.charAt(index) == 'E') then
      index += 1
      var exponentNegative = false
      if index < until && (line.charAt(index) == '+' || line.charAt(index) == '-') then
        exponentNegative = line.charAt(index) == '-'
        index += 1
      var written = 0
      var exponentDigits = 0
      while index < until && isDigit(line.charAt(index)) do
        if written > 1000 then return NoDirect
        written = written * 10 + (line.charAt(index) - '0')
        exponentDigits += 1
        index += 1
      if exponentDigits == 0 then return NoDirect
      exponent += (if exponentNegative then -written else written)
    if index != until then return NoDirect
    finishDirect(mantissa, exponent, negative)

  /** One mantissa digit, or `-1` when appending it would overflow a `Long`. */
  private def accumulateMantissa(mantissa: Long, digit: Int): Long =
    if mantissa > (Long.MaxValue - digit) / 10 then -1L else mantissa * 10 + digit

  /**
   * The bits of a scanned mantissa and exponent, or [[NoDirect]] when the mantissa is past `2^53`
   * or the exponent past 22. A zero mantissa is exactly `±0.0` at any exponent.
   */
  private def finishDirect(mantissa0: Long, exponent0: Int, negative: Boolean): Long =
    if mantissa0 == 0L then java.lang.Double.doubleToLongBits(if negative then -0.0 else 0.0)
    else
      var mantissa = mantissa0
      var exponent = exponent0
      while mantissa % 10L == 0L do
        mantissa /= 10L
        exponent += 1
      if mantissa >= (1L << 53) || exponent.abs > 22 then NoDirect
      else
        val scaled =
          if exponent >= 0 then mantissa.toDouble * powersOfTen(exponent)
          else mantissa.toDouble / powersOfTen(-exponent)
        java.lang.Double.doubleToLongBits(if negative then -scaled else scaled)

  /** `10^k` for `k <= 22`, each exactly representable as a `Double`. */
  private val powersOfTen: Array[Double] = Array(
    1.0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16,
    1e17, 1e18, 1e19, 1e20, 1e21, 1e22,
  )

  /**
   * The decimal as a plain string: the unscaled value with the point inserted `scale` digits from
   * the right, zero-padded. Scale 0 writes no point.
   */
  def decimalString(scale: Int, value: Long): String =
    val digits = java.lang.Math.abs(value).toString
    if scale == 0 then (if value < 0 then "-" else "") + digits
    else
      val padded =
        if digits.length <= scale then "0" * (scale - digits.length + 1) + digits else digits
      val point = padded.length - scale
      val (whole, fraction) = padded.splitAt(point)
      (if value < 0 then "-" else "") + whole + "." + fraction
