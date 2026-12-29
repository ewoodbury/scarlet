package com.ewoodbury.scarlet.io.internal

import java.nio.charset.StandardCharsets

/**
 * Byte-span parsers for the CSV field kinds that used to build a `String` per field: booleans,
 * dates, timestamps, times, and UUIDs. Each accepts exactly the text [[TemporalCodec]] and
 * [[com.ewoodbury.scarlet.core.internal.UuidRule]] accept, and refuses with the same message; a
 * `String` is built only on the failure path, where the message names the offending text. Utf8
 * fields still build the stored string in [[FieldConverter]].
 */
private[io] object FieldText:

  def bool(bytes: Array[Byte], from: Int, until: Int): Boolean =
    if span(bytes, from, until, "true") then true
    else if span(bytes, from, until, "false") then false
    else
      throw new IllegalArgumentException(
        s"'${text(bytes, from, until)}' is not true or false",
      )

  /** The day count of a `YYYY-MM-DD` span, or a refusal naming the expected shape. */
  def day(bytes: Array[Byte], from: Int, until: Int): Int =
    if until - from != 10 then refuseDate()
    else
      readDate(bytes, from) match
        case Some((year, month, day)) if calendarDate(year, month, day) =>
          daysFromCivil(year, month, day)
        case _ => refuseDate()

  /** The microseconds of a `YYYY-MM-DD[T ]HH:MM:SS[.ffffff]` span, or a refusal. */
  def micros(bytes: Array[Byte], from: Int, until: Int): Long =
    val dot = indexOf(bytes, from, until, '.')
    val baseEnd = if dot < 0 then until else dot
    val seconds = epoch(bytes, from, baseEnd) match
      case Some(value) => value
      case None =>
        throw new IllegalArgumentException(
          "not a TIMESTAMP, expected YYYY-MM-DDTHH:MM:SS[.ffffff]",
        )
    if dot < 0 then seconds * 1_000_000L
    else
      val fraction = fractionMicros(bytes, dot + 1, until) match
        case Some(value) => value
        case None =>
          throw new IllegalArgumentException("a TIMESTAMP fraction must be 1 to 6 digits")
      seconds * 1_000_000L + fraction

  /** The microseconds since midnight of a `HH:MM:SS[.ffffff]` span, or a refusal. */
  def time(bytes: Array[Byte], from: Int, until: Int): Long =
    val dot = indexOf(bytes, from, until, '.')
    val baseEnd = if dot < 0 then until else dot
    if baseEnd - from != 8 then refuseTime()
    else if dot >= 0 && indexOf(bytes, dot + 1, until, '.') >= 0 then refuseTime()
    else
      clock(bytes, from) match
        case Some((hour, minute, second)) =>
          val fraction =
            if dot < 0 then 0L
            else
              fractionMicros(bytes, dot + 1, until) match
                case Some(value) => value
                case None => refuseTime()
          (hour.toLong * 3600L + minute.toLong * 60L + second.toLong) * 1_000_000L + fraction
        case None => refuseTime()

  /** The `(msb, lsb)` pair of a canonical UUID span, upper-case hex included. */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  def uuid(bytes: Array[Byte], from: Int, until: Int): (Long, Long) =
    if until - from != 36 then refuseUuid(bytes, from, until)
    if bytes(from + 8) != '-' || bytes(from + 13) != '-' || bytes(from + 18) != '-' ||
      bytes(from + 23) != '-'
    then refuseUuid(bytes, from, until)
    var msb = 0L
    var lsb = 0L
    var digit = 0
    var index = 0
    while index < 36 do
      if index == 8 || index == 13 || index == 18 || index == 23 then ()
      else
        val value = hex(bytes(from + index)) match
          case Some(found) => found
          case None =>
            throw new IllegalArgumentException(
              s"'${(bytes(from + index) & 0xff).toChar}' is not a hex digit in a UUID text",
            )
        if digit < 16 then msb = (msb << 4) | value
        else lsb = (lsb << 4) | value
        digit += 1
      index += 1
    (msb, lsb)

  private def epoch(bytes: Array[Byte], from: Int, until: Int): Option[Long] =
    if until - from == 10 then
      readDate(bytes, from)
        .filter { case (year, month, day) => calendarDate(year, month, day) }
        .map { case (year, month, day) => daysFromCivil(year, month, day).toLong * 86_400L }
    else if until - from == 19 && (bytes(from + 10) == ' ' || bytes(from + 10) == 'T') then
      for
        (year, month, day) <- readDate(bytes, from).filter { case (y, m, d) =>
          calendarDate(y, m, d)
        }
        (hour, minute, second) <- clock(bytes, from + 11)
      yield daysFromCivil(year, month, day).toLong * 86_400L +
        hour.toLong * 3600L + minute.toLong * 60L + second.toLong
    else None

  private def readDate(bytes: Array[Byte], from: Int): Option[(Int, Int, Int)] =
    for
      high <- pair(bytes, from)
      low <- pair(bytes, from + 2)
      month <- pair(bytes, from + 5)
      day <- pair(bytes, from + 8)
      if bytes(from + 4) == '-' && bytes(from + 7) == '-'
    yield (high * 100 + low, month, day)

  private def clock(bytes: Array[Byte], from: Int): Option[(Int, Int, Int)] =
    for
      hour <- pair(bytes, from)
      minute <- pair(bytes, from + 3)
      second <- pair(bytes, from + 6)
      if bytes(from + 2) == ':' && bytes(from + 5) == ':' && hour <= 23 && minute <= 59 &&
        second <= 59
    yield (hour, minute, second)

  private def pair(bytes: Array[Byte], from: Int): Option[Int] =
    for
      tens <- digit(bytes, from)
      ones <- digit(bytes, from + 1)
    yield tens * 10 + ones

  private def digit(bytes: Array[Byte], at: Int): Option[Int] =
    val b = bytes(at)
    if b >= '0' && b <= '9' then Some(b - '0') else None

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def fractionMicros(bytes: Array[Byte], from: Int, until: Int): Option[Long] =
    if until - from < 1 || until - from > 6 then None
    else
      var significant = 0L
      var at = from
      while at < until do
        digit(bytes, at) match
          case Some(value) => significant = significant * 10L + value
          case None => return None
        at += 1
      Some(significant * fractionPowers(6 - (until - from)))

  private val fractionPowers = Array(1L, 10L, 100L, 1000L, 10000L, 100000L, 1000000L)

  private def span(bytes: Array[Byte], from: Int, until: Int, word: String): Boolean =
    until - from == word.length &&
      (0 until word.length).forall(index => bytes(from + index) == word.charAt(index).toByte)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def indexOf(bytes: Array[Byte], from: Int, until: Int, target: Byte): Int =
    var at = from
    while at < until do
      if bytes(at) == target then return at
      at += 1
    -1

  private def text(bytes: Array[Byte], from: Int, until: Int): String =
    new String(bytes, from, until, StandardCharsets.UTF_8)

  private def hex(b: Byte): Option[Int] =
    if b >= '0' && b <= '9' then Some(b - '0')
    else if b >= 'a' && b <= 'f' then Some(b - 'a' + 10)
    else if b >= 'A' && b <= 'F' then Some(b - 'A' + 10)
    else None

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

  // Howard Hinnant's public-domain days-from-civil, as DateRule uses it.
  private def daysFromCivil(year: Int, month: Int, day: Int): Int =
    val shifted = if month <= 2 then year - 1 else year
    val era = if shifted >= 0 then shifted / 400 else (shifted - 399) / 400
    val yearOfEra = shifted - era * 400
    val monthIndex = if month > 2 then month - 3 else month + 9
    val dayOfYear = (153 * monthIndex + 2) / 5 + day - 1
    val dayOfEra = yearOfEra * 365 + yearOfEra / 4 - yearOfEra / 100 + dayOfYear
    (era.toLong * 146097L + dayOfEra.toLong - 719468L).toInt

  private def refuseDate(): Nothing =
    throw new IllegalArgumentException("not a DATE, expected YYYY-MM-DD")

  private def refuseTime(): Nothing =
    throw new IllegalArgumentException("not a TIME, expected HH:MM:SS[.ffffff]")

  private def refuseUuid(bytes: Array[Byte], from: Int, until: Int): Nothing =
    throw new IllegalArgumentException(
      s"'${text(bytes, from, until)}' is not a canonical UUID text",
    )
