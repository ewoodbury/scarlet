package com.ewoodbury.scarlet.io

import com.ewoodbury.scarlet.core.DateRule

/**
 * The text forms of DATE, TIMESTAMP, and TIME for the text readers and writers, on the same
 * temporal engine as the kernels: a DATE is `YYYY-MM-DD` (days since 1970-01-01), a TIMESTAMP is
 * `YYYY-MM-DDTHH:MM:SS` with an optional one-to-six-digit fraction (microseconds since
 * 1970-01-01T00:00:00), and a TIME is `HH:MM:SS` with an optional one-to-six-digit fraction
 * (microseconds since midnight). There is no time zone, and a year outside 0001..9999 has no text
 * form.
 *
 * On read the date and clock may be joined by a space or a `T`, the shapes the calendar rules
 * accept; on write the separator is always `T`, and the fraction is written only when it is
 * non-zero, as exactly six digits. A negative timestamp floors: the second before the epoch is the
 * previous day, and a fraction always counts forward from the start of its second.
 */
private[io] object TemporalCodec:

  private val microsPerSecond = 1_000_000L
  private val secondsPerDay = 86_400L
  private val fractionPowers = Array(1L, 10L, 100L, 1000L, 10000L, 100000L, 1000000L)

  /** The day count of a `YYYY-MM-DD` text, or a refusal naming the expected shape. */
  def day(text: String): Int =
    DateRule
      .parseDay(text)
      .getOrElse(throw new IllegalArgumentException("not a DATE, expected YYYY-MM-DD"))

  /**
   * The microseconds of a `YYYY-MM-DDTHH:MM:SS[.ffffff]` text, the fraction optional and one to
   * six digits. A date with no clock is midnight.
   */
  def micros(text: String): Long =
    val dot = text.indexOf('.')
    val base = if dot < 0 then text else text.substring(0, dot)
    val seconds = DateRule
      .parseEpoch(base)
      .getOrElse(
        throw new IllegalArgumentException(
          "not a TIMESTAMP, expected YYYY-MM-DDTHH:MM:SS[.ffffff]",
        ),
      )
    val fraction = if dot < 0 then 0L else fractionMicros(text.substring(dot + 1))
    seconds * microsPerSecond + fraction

  /** The microseconds since midnight of a `HH:MM:SS[.ffffff]` text. */
  def time(text: String): Long =
    DateRule
      .parseTime(text)
      .getOrElse(throw new IllegalArgumentException("not a TIME, expected HH:MM:SS[.ffffff]"))

  /**
   * The `HH:MM:SS[.ffffff]` text of a microsecond count: the fraction appears only when it is
   * non-zero, as exactly six digits. A value outside 00:00:00..23:59:59.999999 is a refusal.
   */
  def timeText(micros: Long): String =
    DateRule
      .timeText(micros)
      .getOrElse(throw new IllegalArgumentException(s"$micros is not a TIME"))

  /** The `YYYY-MM-DD` text of a day count; a year outside 0001..9999 is a refusal. */
  def dayText(days: Int): String =
    val year = DateRule.yearOfDay(days)
    requireYear(year)
    s"${padded(year, 4)}-${padded(DateRule.monthOfDay(days), 2)}-${padded(DateRule.dayOfMonth(days), 2)}"

  /**
   * The `YYYY-MM-DDTHH:MM:SS[.ffffff]` text of a microsecond count: the fraction appears only when
   * it is non-zero, as exactly six digits. A year outside 0001..9999 is a refusal.
   */
  def microsText(micros: Long): String =
    val seconds = floorDiv(micros, microsPerSecond)
    val fraction = floorMod(micros, microsPerSecond)
    val year = DateRule.yearOfEpoch(seconds)
    requireYear(year)
    val secondOfDay = floorMod(seconds, secondsPerDay)
    val hour = (secondOfDay / 3600L).toInt
    val minute = ((secondOfDay % 3600L) / 60L).toInt
    val second = (secondOfDay % 60L).toInt
    val date =
      s"${padded(year, 4)}-${padded(DateRule.monthOfEpoch(seconds), 2)}-${padded(DateRule.dayOfEpoch(seconds), 2)}"
    val clock =
      s"${padded(hour, 2)}:${padded(minute, 2)}:${padded(second, 2)}"
    if fraction == 0L then date + "T" + clock
    else s"${date}T${clock}.${padded(fraction.toInt, 6)}"

  /** The decimal text of a non-negative value, zero-padded on the left to `width` digits. */
  private def padded(value: Int, width: Int): String =
    val text = value.toString
    if text.length >= width then text else "0" * (width - text.length) + text

  private def fractionMicros(digits: String): Long =
    if digits.isEmpty || digits.length > 6 || !digits.forall(isDigit) then
      throw new IllegalArgumentException("a TIMESTAMP fraction must be 1 to 6 digits")
    val significant = digits.foldLeft(0L)((acc, digit) => acc * 10L + (digit - '0'))
    significant * fractionPowers(6 - digits.length)

  private def requireYear(year: Int): Unit =
    if year < 1 || year > 9999 then
      throw new IllegalArgumentException(
        s"the year $year is outside the writable range 0001..9999",
      )

  private def isDigit(c: Char): Boolean = c >= '0' && c <= '9'

  private def floorDiv(value: Long, divisor: Long): Long =
    val quotient = value / divisor
    if value % divisor < 0L then quotient - 1L else quotient

  private def floorMod(value: Long, divisor: Long): Long =
    val remainder = value % divisor
    if remainder < 0L then remainder + divisor else remainder
