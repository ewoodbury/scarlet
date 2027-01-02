package com.ewoodbury.scarlet.core.internal

/**
 * Civil dates and timestamps on the proleptic Gregorian calendar.
 *
 * A date is days since 1970-01-01. A timestamp is seconds since 1970-01-01T00:00:00. There is no
 * time zone. Division of a negative timestamp floors, so the second before the epoch is the
 * previous day.
 *
 * The text forms are the I/O ones: a date is `YYYY-MM-DD`, and a timestamp is
 * `YYYY-MM-DD[T ]HH:MM:SS` with an optional one-to-six-digit fraction on the microsecond reads. A
 * write always uses `T`, writes the fraction only when it is non-zero as exactly six digits, and
 * has no text for a year outside 0001..9999.
 */
/**
 * Codes for a calendar step or a `date_trunc` unit. Hour, minute, and second are steps only. Week
 * and quarter are truncations only.
 */
private[scarlet] object DateUnits:
  val Day: Int = 0
  val Month: Int = 1
  val Year: Int = 2
  val Hour: Int = 3
  val Minute: Int = 4
  val Second: Int = 5
  val Week: Int = 6
  val Quarter: Int = 7

private[scarlet] object DateRule:

  /**
   * Days since 1970-01-01 for `YYYY-MM-DD`.
   *
   * The year is 1 through 9999. None when the text has any other shape, including a time, or the
   * calendar date does not exist.
   */
  def parseDay(text: String): Option[Int] =
    dateParts(text).map { (year, month, day) =>
      daysFromCivil(year, month, day)
    }

  /**
   * The date part of a SQL string cast to DATE: surrounding ASCII spaces are trimmed, then either
   * a `YYYY-MM-DD` date or a valid `YYYY-MM-DD[T ]HH:MM:SS` timestamp with an optional
   * one-to-six-digit fraction. None for any other shape, including an invalid calendar date or
   * clock. [[parseDay]] itself stays strict for the I/O readers.
   */
  def parseDateText(text: String): Option[Int] =
    val trimmed = text.dropWhile(_ == ' ').reverse.dropWhile(_ == ' ').reverse
    parseDay(trimmed).orElse(parseMicros(trimmed).map(floorDay))

  /**
   * Seconds since 1970-01-01T00:00:00.
   *
   * A `YYYY-MM-DD` date is midnight. A timestamp is `YYYY-MM-DD HH:MM:SS` or
   * `YYYY-MM-DDTHH:MM:SS`, with hours 0 through 23 and minutes and seconds 0 through 59. None for
   * a fraction, a zone, or any other shape. The date part uses the same rules as [[parseDay]].
   */
  def parseEpoch(text: String): Option[Long] =
    dateAndClock(text) match
      case Some((date, hour, minute, second)) =>
        parseDay(date).map { day =>
          day.toLong * SecondsPerDay + hour.toLong * 3600L + minute.toLong * 60L + second.toLong
        }
      case None => None

  /**
   * Microseconds since 1970-01-01T00:00:00 of a `YYYY-MM-DD[T ]HH:MM:SS[.ffffff]` text. The
   * fraction is optional and one to six digits; a date with no clock is midnight. A fraction
   * always counts forward from the start of its second, so a negative second floors to the
   * previous day. None for any other shape.
   */
  def parseMicros(text: String): Option[Long] =
    val dot = text.indexOf('.')
    if dot < 0 then parseEpoch(text).map(_ * MicrosPerSecond)
    else
      for
        seconds <- parseEpoch(text.substring(0, dot))
        fraction <- fractionMicros(text.substring(dot + 1))
      yield seconds * MicrosPerSecond + fraction

  /** Calendar year of a day count. A negative day is a date before 1970. */
  def yearOfDay(day: Int): Int = yearNumber(day.toLong)

  /** Calendar month of a day count, from 1 to 12. */
  def monthOfDay(day: Int): Int = monthNumber(day.toLong)

  /** Day of the month for a day count, from 1 to 31. */
  def dayOfMonth(day: Int): Int = dateNumber(day.toLong)

  /** Calendar year of an epoch second. A negative epoch is a time before 1970. */
  def yearOfEpoch(epoch: Long): Int = yearNumber(epochDay(epoch))

  /** Calendar month of an epoch second, from 1 to 12. */
  def monthOfEpoch(epoch: Long): Int = monthNumber(epochDay(epoch))

  /** Day of the month for an epoch second, from 1 to 31. */
  def dayOfEpoch(epoch: Long): Int = dateNumber(epochDay(epoch))

  /** Hour of a day count. A date is midnight, so the hour is 0. */
  def hourOfDay(_day: Int): Int = 0

  /** Second of a day count. A date is midnight, so the second is 0. */
  def secondOfDay(_day: Int): Int = 0

  /** Clock hour of an epoch second, from 0 to 23. A negative epoch floors to the previous day. */
  def hourOfEpoch(epoch: Long): Int =
    (floorMod(epoch, SecondsPerDay) / 3600L).toInt

  /**
   * Clock second of an epoch second, from 0 to 59. A negative epoch floors to the previous second.
   */
  def secondOfEpoch(epoch: Long): Int =
    floorMod(epoch, 60L).toInt

  /**
   * Day of week of a day count: Sunday is 0 and Saturday is 6. 1970-01-01 is Thursday (4).
   */
  def dowOfDay(day: Int): Int =
    dowOfCivilDay(day.toLong)

  /** Day of week of an epoch second, Sunday is 0 and Saturday is 6. */
  def dowOfEpoch(epoch: Long): Int = dowOfCivilDay(epochDay(epoch))

  /** Day of year of a day count, from 1 to 366. */
  def doyOfDay(day: Int): Int =
    doyOfCivilDay(day.toLong)

  /** Day of year of an epoch second, from 1 to 366. */
  def doyOfEpoch(epoch: Long): Int = doyOfCivilDay(epochDay(epoch))

  /** Calendar quarter of a day count, from 1 to 4. */
  def quarterOfDay(day: Int): Int =
    quarterOfCivilDay(day.toLong)

  /** Calendar quarter of an epoch second, from 1 to 4. */
  def quarterOfEpoch(epoch: Long): Int = quarterOfCivilDay(epochDay(epoch))

  /** ISO 8601 week of a day count, from 1 to 53. */
  def weekOfDay(day: Int): Int =
    weekOfCivilDay(day.toLong)

  /** ISO 8601 week of an epoch second, from 1 to 53. */
  def weekOfEpoch(epoch: Long): Int = weekOfCivilDay(epochDay(epoch))

  /** ISO day of week of a day count: Monday is 1 and Sunday is 7. */
  def isodowOfDay(day: Int): Int =
    isoDowOf(day.toLong)

  /** ISO day of week of an epoch second: Monday is 1 and Sunday is 7. */
  def isodowOfEpoch(epoch: Long): Int = isoDowOf(epochDay(epoch))

  /**
   * ISO 8601 year of a day count. A day near 1 January can belong to the previous or next ISO
   * year.
   */
  def isoyearOfDay(day: Int): Int =
    isoyearOfCivilDay(day.toLong)

  /** ISO 8601 year of an epoch second. */
  def isoyearOfEpoch(epoch: Long): Int = isoyearOfCivilDay(epochDay(epoch))

  /** `day` minus `count` days. A negative count adds days. */
  def minusDays(day: Int, count: Int): Int =
    day - count

  /**
   * Move `day` by `count` calendar months, clamping to the target month's last day. `2024-01-31`
   * plus one month is `2024-02-29`. None when the year leaves 0001..9999.
   */
  def shiftMonths(day: Int, months: Int): Option[Int] =
    val total = yearOfDay(day) * 12 + (monthOfDay(day) - 1) + months
    val year = Math.floorDiv(total, 12)
    val month = Math.floorMod(total, 12) + 1
    dayOf(year, month, 1).flatMap { first =>
      val clamped = Math.min(dayOfMonth(day), dayOfMonth(lastDayOf(first)))
      dayOf(year, month, clamped)
    }

  /** Midnight, in microseconds, of a day count. */
  def midnightMicros(day: Int): Long = day.toLong * MicrosPerDay

  /**
   * The first day of `unit` containing `day`. Week is the ISO week, Monday through Sunday. None
   * when the year leaves 0001..9999.
   */
  def truncDay(day: Int, unit: Int): Option[Int] =
    unit match
      case DateUnits.Day => Some(day)
      case DateUnits.Week => Some(minusDays(day, isodowOfDay(day) - 1))
      case DateUnits.Month => dayOf(yearOfDay(day), monthOfDay(day), 1)
      case DateUnits.Quarter =>
        val start = ((monthOfDay(day) - 1) / 3) * 3 + 1
        dayOf(yearOfDay(day), start, 1)
      case DateUnits.Year => dayOf(yearOfDay(day), 1, 1)
      case _ => None

  /**
   * The day count of a calendar `year`, `month`, and `day`, or `None` when the date does not
   * exist: a year outside 0001..9999, a month outside 1..12, or a day past the month's length.
   */
  def dayOf(year: Int, month: Int, day: Int): Option[Int] =
    if calendarDate(year, month, day) then Some(daysFromCivil(year, month, day)) else None

  /** The day count of the last day of the month containing `day`. */
  def lastDayOf(day: Int): Int =
    civilFromDays(day.toLong) match
      case (year, month, _) => daysFromCivil(year, month, daysInMonth(year, month))

  /**
   * The first of the next month when `day` is the first of a month.
   *
   * December wraps to January of the next year. None when the day of the month is not 1.
   */
  def plusMonth(day: Int): Option[Int] =
    civilFromDays(day.toLong) match
      case (_, _, dateDay) if dateDay != 1 => None
      case (year, 12, _) => Some(daysFromCivil(year + 1, 1, 1))
      case (year, month, _) => Some(daysFromCivil(year, month + 1, 1))

  /**
   * The `YYYY-MM-DD` text of a day count. None when the year is outside 0001..9999, which has no
   * text form.
   */
  def dayText(days: Int): Option[String] =
    civilFromDays(days.toLong) match
      case (year, month, day) if writableYear(year) =>
        Some(s"${padded(year, 4)}-${padded(month, 2)}-${padded(day, 2)}")
      case _ => None

  /** True when `micros` is a valid time of day, 00:00:00 through 23:59:59.999999. */
  def validTime(micros: Long): Boolean = micros >= 0L && micros < MicrosPerDay

  /** Refuses a time outside 00:00:00 through 23:59:59.999999. */
  def requireTime(micros: Long): Unit =
    if !validTime(micros) then
      throw new IllegalArgumentException(
        s"time micros $micros is outside 0..${MicrosPerDay - 1L}",
      )

  /**
   * Microseconds since midnight of a `HH:MM:SS[.ffffff]` text. The fraction is optional and one to
   * six digits. None for any other shape or a time outside 00:00:00 through 23:59:59.999999.
   */
  def parseTime(text: String): Option[Long] =
    val dot = text.indexOf('.')
    val base = if dot < 0 then text else text.substring(0, dot)
    if base.length != 8 then None
    else
      clockAt(base, 0) match
        case Some((hour, minute, second)) =>
          val fraction =
            if dot < 0 then Some(0L)
            else if text.indexOf('.', dot + 1) >= 0 then None
            else fractionMicros(text.substring(dot + 1))
          fraction.map { micros =>
            (hour.toLong * 3600L + minute.toLong * 60L + second.toLong) * MicrosPerSecond + micros
          }
        case None => None

  /**
   * The `HH:MM:SS[.ffffff]` text of a time of day. The fraction appears only when it is non-zero,
   * as exactly six digits. None when the value is outside 00:00:00 through 23:59:59.999999.
   */
  def timeText(micros: Long): Option[String] =
    if !validTime(micros) then None
    else
      val seconds = micros / MicrosPerSecond
      Some(withFraction(clockText(seconds), micros % MicrosPerSecond))

  /**
   * The `YYYY-MM-DDTHH:MM:SS[.ffffff]` text of a microsecond count. The fraction appears only when
   * it is non-zero, as exactly six digits. A negative count floors. None when the year is outside
   * 0001..9999.
   */
  def microsText(micros: Long): Option[String] =
    val seconds = floorDiv(micros, MicrosPerSecond)
    val year = yearOfEpoch(seconds)
    if !writableYear(year) then None
    else
      val date =
        s"${padded(year, 4)}-${padded(monthOfEpoch(seconds), 2)}-${padded(dayOfEpoch(seconds), 2)}"
      Some(withFraction(date + "T" + clockText(seconds), floorMod(micros, MicrosPerSecond)))

  /** The day count of a microsecond count, flooring toward the day before the epoch. */
  def floorDay(micros: Long): Int =
    floorDiv(micros, MicrosPerDay).toInt

  /** Whole seconds of a microsecond count, flooring toward the previous second. */
  def secondsOf(micros: Long): Long =
    floorDiv(micros, MicrosPerSecond)

  private val MicrosPerSecond = 1_000_000L

  private val MicrosPerDay = 86_400_000_000L

  private val FractionPowers = Array(1L, 10L, 100L, 1000L, 10000L, 100000L, 1000000L)

  private def fractionMicros(digits: String): Option[Long] =
    if digits.isEmpty || digits.length > 6 || !digits.forall(isDigit) then None
    else
      val significant = digits.foldLeft(0L)((acc, digit) => acc * 10L + (digit - '0'))
      Some(significant * FractionPowers(6 - digits.length))

  private def writableYear(year: Int): Boolean = year >= 1 && year <= 9999

  private def padded(value: Int, width: Int): String =
    val text = value.toString
    if text.length >= width then text else "0" * (width - text.length) + text

  private def isDigit(character: Char): Boolean = character >= '0' && character <= '9'

  private val DateLength = 10

  private val TimestampLength = 19

  private val SecondsPerDay = 86400L

  private def dateParts(text: String): Option[(Int, Int, Int)] =
    if text.length == DateLength then readDate(text) else None

  private def readDate(text: String): Option[(Int, Int, Int)] =
    (
      digitQuad(text, 0),
      isChar(text, 4, '-'),
      digitPair(text, 5),
      isChar(text, 7, '-'),
      digitPair(text, 8),
    ) match
      case (Some(year), true, Some(month), true, Some(day)) if calendarDate(year, month, day) =>
        Some((year, month, day))
      case _ => None

  private def dateAndClock(text: String): Option[(String, Int, Int, Int)] =
    if text.length == DateLength then Some((text, 0, 0, 0))
    else if text.length == TimestampLength && clockSeparator(text) then readClock(text)
    else None

  private def clockSeparator(text: String): Boolean =
    isChar(text, DateLength, ' ') || isChar(text, DateLength, 'T')

  private def readClock(text: String): Option[(String, Int, Int, Int)] =
    clockAt(text, 11).map { (hour, minute, second) =>
      (text.substring(0, DateLength), hour, minute, second)
    }

  /** `HH:MM:SS` at `at`, or none when the clock is missing or out of range. */
  private def clockAt(text: String, at: Int): Option[(Int, Int, Int)] =
    (
      digitPair(text, at),
      isChar(text, at + 2, ':'),
      digitPair(text, at + 3),
      isChar(text, at + 5, ':'),
      digitPair(text, at + 6),
    ) match
      case (Some(hour), true, Some(minute), true, Some(second))
          if validClock(hour, minute, second) =>
        Some((hour, minute, second))
      case _ => None

  /** `HH:MM:SS` of an epoch second. A negative second floors onto the previous day. */
  private def clockText(seconds: Long): String =
    val minute = (floorMod(seconds, 3600L) / 60L).toInt
    s"${padded(hourOfEpoch(seconds), 2)}:${padded(minute, 2)}:${padded(secondOfEpoch(seconds), 2)}"

  /** Appends a six-digit fraction only when it is non-zero. */
  private def withFraction(text: String, fraction: Long): String =
    if fraction == 0L then text else s"$text.${padded(fraction.toInt, 6)}"

  private def validClock(hour: Int, minute: Int, second: Int): Boolean =
    hour <= 23 && minute <= 59 && second <= 59

  private def digitQuad(text: String, at: Int): Option[Int] =
    (digitPair(text, at), digitPair(text, at + 2)) match
      case (Some(high), Some(low)) => Some(high * 100 + low)
      case _ => None

  private def digitPair(text: String, at: Int): Option[Int] =
    (digit(text, at), digit(text, at + 1)) match
      case (Some(tens), Some(ones)) => Some(tens * 10 + ones)
      case _ => None

  private def digit(text: String, at: Int): Option[Int] =
    val character = text.charAt(at)
    if character >= '0' && character <= '9' then Some(character - '0') else None

  private def isChar(text: String, at: Int, expected: Char): Boolean =
    text.charAt(at) == expected

  private def calendarDate(year: Int, month: Int, day: Int): Boolean =
    year >= 1 && year <= 9999 && month >= 1 && month <= 12 && day >= 1 &&
      day <= daysInMonth(year, month)

  private def daysInMonth(year: Int, month: Int): Int =
    month match
      case 1 | 3 | 5 | 7 | 8 | 10 | 12 => 31
      case 4 | 6 | 9 | 11 => 30
      case 2 => if leapYear(year) then 29 else 28
      case _ => 0

  private def leapYear(year: Int): Boolean =
    year % 4 == 0 && (year % 100 != 0 || year % 400 == 0)

  // Howard Hinnant's public-domain days-from-civil. Negative eras use the toward-zero bias.
  private def daysFromCivil(year: Int, month: Int, day: Int): Int =
    val shifted = if month <= 2 then year - 1 else year
    val era = if shifted >= 0 then shifted / 400 else (shifted - 399) / 400
    val yearOfEra = shifted - era * 400
    val monthIndex = if month > 2 then month - 3 else month + 9
    val dayOfYear = (153 * monthIndex + 2) / 5 + day - 1
    val dayOfEra = yearOfEra * 365 + yearOfEra / 4 - yearOfEra / 100 + dayOfYear
    (era.toLong * 146097L + dayOfEra.toLong - 719468L).toInt

  private def civilFromDays(dayCount: Long): (Int, Int, Int) =
    val packed = packedCivil(dayCount)
    ((packed >> 16).toInt, ((packed >> 8) & 0xffL).toInt, (packed & 0xffL).toInt)

  /** Year, month and day packed into one long, avoiding a tuple for single-part extracts. */
  private def packedCivil(dayCount: Long): Long =
    val shifted = dayCount + 719468L
    val era =
      if shifted >= 0L then shifted / 146097L else (shifted - 146096L) / 146097L
    val dayOfEra = (shifted - era * 146097L).toInt
    val yearOfEra =
      (dayOfEra - dayOfEra / 1460 + dayOfEra / 36524 - dayOfEra / 146096) / 365
    val year = yearOfEra.toLong + era * 400L
    val dayOfYear = dayOfEra - (365 * yearOfEra + yearOfEra / 4 - yearOfEra / 100)
    val monthPart = (5 * dayOfYear + 2) / 153
    val day = dayOfYear - (153 * monthPart + 2) / 5 + 1
    val month = if monthPart < 10 then monthPart + 3 else monthPart - 9
    val fullYear = if month <= 2 then year + 1L else year
    (fullYear << 16) | (month.toLong << 8) | day.toLong

  private def dowOfCivilDay(dayCount: Long): Int =
    floorMod(dayCount + 4L, 7L).toInt

  private def doyOfCivilDay(dayCount: Long): Int =
    civilFromDays(dayCount) match
      case (year, _, _) => (dayCount - daysFromCivil(year, 1, 1).toLong + 1L).toInt

  private def quarterOfCivilDay(dayCount: Long): Int =
    civilFromDays(dayCount) match
      case (_, month, _) => (month - 1) / 3 + 1

  /**
   * ISO week of the Thursday of this week. Week 1 is the week that contains 4 January, so a day
   * near 1 January can belong to the previous or next ISO year.
   */
  private def weekOfCivilDay(dayCount: Long): Int =
    val thursday = thursdayOf(dayCount)
    civilFromDays(thursday) match
      case (isoYear, _, _) =>
        val jan4 = daysFromCivil(isoYear, 1, 4).toLong
        val week1Thursday = thursdayOf(jan4)
        ((thursday - week1Thursday) / 7L + 1L).toInt

  private def isoyearOfCivilDay(dayCount: Long): Int =
    civilFromDays(thursdayOf(dayCount)) match
      case (isoYear, _, _) => isoYear

  private def thursdayOf(dayCount: Long): Long =
    dayCount + (4L - isoDowOf(dayCount).toLong)

  /** Monday is 1 and Sunday is 7. */
  private def isoDowOf(dayCount: Long): Int =
    val sundayZero = dowOfCivilDay(dayCount)
    if sundayZero == 0 then 7 else sundayZero

  /** Day count of an epoch second, flooring toward the day before the epoch. */
  private def epochDay(epoch: Long): Long = floorDiv(epoch, SecondsPerDay)

  private def yearNumber(dayCount: Long): Int = (packedCivil(dayCount) >> 16).toInt

  private def monthNumber(dayCount: Long): Int =
    ((packedCivil(dayCount) >> 8) & 0xffL).toInt

  private def dateNumber(dayCount: Long): Int = (packedCivil(dayCount) & 0xffL).toInt

  private def floorDiv(value: Long, divisor: Long): Long =
    val quotient = value / divisor
    if value % divisor < 0L then quotient - 1L else quotient

  private def floorMod(value: Long, divisor: Long): Long =
    val remainder = value % divisor
    if remainder < 0L then remainder + divisor else remainder
