package com.ewoodbury.scarlet.io

import java.nio.charset.StandardCharsets

import com.ewoodbury.scarlet.core.DecimalRules

/**
 * Strict numeric codecs shared by the CSV and NDJSON readers and writers. Parsing refuses what a
 * strict grammar refuses: no trailing text, no `+` where the format does not allow one, no leading
 * zeros the grammar forbids, and no value that does not fit the target. The short reason goes into
 * the exception; the reader wraps it with the line and the column name.
 */
// The scanners below are index loops over a span; the positions are the loop state (the same
// shape [[com.ewoodbury.scarlet.core.DecimalRules]] uses).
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
    val value = signed(bytes, from, until, 19)
    if value < Int.MinValue.toLong || value > Int.MaxValue.toLong then
      throw new IllegalArgumentException("outside the Int32 range")
    value.toInt

  /** Parses an `Int64` from a byte span. `-` is the only sign; whitespace and `+` are refused. */
  def int64(bytes: Array[Byte], from: Int, until: Int): Long =
    signed(bytes, from, until, 19)

  private def signed(bytes: Array[Byte], from: Int, until: Int, maxDigits: Int): Long =
    var index = from
    var negative = false
    if index < until && bytes(index) == '-' then
      negative = true
      index += 1
    if index == until then throw new IllegalArgumentException("no digits")
    if until - index > maxDigits then throw new IllegalArgumentException("too many digits")
    var value = 0L
    while index < until do
      val digit = bytes(index) - '0'
      if digit < 0 || digit > 9 then throw new IllegalArgumentException("not a decimal digit")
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
    DecimalRules.check(precision, scale)
    var index = from
    var negative = false
    if index < until && bytes(index) == '-' then
      negative = true
      index += 1
    var whole = 0L
    var wholeDigits = 0
    try
      while index < until && isDigit(bytes(index)) do
        whole = Math.multiplyExact(whole, 10L) + (bytes(index) - '0')
        wholeDigits += 1
        index += 1
      if wholeDigits == 0 then throw new IllegalArgumentException("no integer digits")
      var value = Math.multiplyExact(whole, DecimalRules.pow10(scale))
      if index < until && bytes(index) == '.' then
        index += 1
        var fraction = 0L
        var fractionDigits = 0
        while index < until && isDigit(bytes(index)) do
          if fractionDigits < scale then
            fraction = fraction * 10 + (bytes(index) - '0')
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
    java.lang.Double.parseDouble(new String(bytes, from, until, StandardCharsets.UTF_8))

  /** Parses a `Float32` after [[numberShape]] accepted the span. */
  def float(bytes: Array[Byte], from: Int, until: Int): Float =
    java.lang.Float.parseFloat(new String(bytes, from, until, StandardCharsets.UTF_8))

  /** The char-span variants the NDJSON reader uses; the grammar is the same as the byte spans. */
  def int32(line: String, from: Int, until: Int): Int =
    val value = signed(line, from, until, 19)
    if value < Int.MinValue.toLong || value > Int.MaxValue.toLong then
      throw new IllegalArgumentException("outside the Int32 range")
    value.toInt

  def int64(line: String, from: Int, until: Int): Long =
    signed(line, from, until, 19)

  private def signed(line: String, from: Int, until: Int, maxDigits: Int): Long =
    var index = from
    var negative = false
    if index < until && line.charAt(index) == '-' then
      negative = true
      index += 1
    if index == until then throw new IllegalArgumentException("no digits")
    if until - index > maxDigits then throw new IllegalArgumentException("too many digits")
    var value = 0L
    while index < until do
      val char = line.charAt(index)
      if char < '0' || char > '9' then throw new IllegalArgumentException("not a decimal digit")
      val digit = char - '0'
      if negative then
        if value < (Long.MinValue + digit) / 10 then
          throw new IllegalArgumentException("outside the Int64 range")
        value = value * 10 - digit
      else
        if value > (Long.MaxValue - digit) / 10 then
          throw new IllegalArgumentException("outside the Int64 range")
        value = value * 10 + digit
      index += 1
    value

  def decimal(
      line: String,
      from: Int,
      until: Int,
      precision: Int,
      scale: Int,
  ): Long =
    DecimalRules.check(precision, scale)
    var index = from
    var negative = false
    if index < until && line.charAt(index) == '-' then
      negative = true
      index += 1
    var whole = 0L
    var wholeDigits = 0
    try
      while index < until && isDigit(line.charAt(index)) do
        whole = Math.multiplyExact(whole, 10L) + (line.charAt(index) - '0')
        wholeDigits += 1
        index += 1
      if wholeDigits == 0 then throw new IllegalArgumentException("no integer digits")
      var value = Math.multiplyExact(whole, DecimalRules.pow10(scale))
      if index < until && line.charAt(index) == '.' then
        index += 1
        var fraction = 0L
        var fractionDigits = 0
        while index < until && isDigit(line.charAt(index)) do
          if fractionDigits < scale then
            fraction = fraction * 10 + (line.charAt(index) - '0')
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

  /** Parses a `Float64` from a char span after [[jsonNumberShape]] accepted it. */
  def double(line: String, from: Int, until: Int): Double =
    java.lang.Double.parseDouble(line.substring(from, until))

  /** Parses a `Float32` from a char span after [[jsonNumberShape]] accepted it. */
  def float(line: String, from: Int, until: Int): Float =
    java.lang.Float.parseFloat(line.substring(from, until))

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
