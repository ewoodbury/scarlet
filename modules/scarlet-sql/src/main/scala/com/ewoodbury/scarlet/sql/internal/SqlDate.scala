package com.ewoodbury.scarlet.sql.internal

import java.util.Locale

import net.sf.jsqlparser.expression.*
import net.sf.jsqlparser.expression.operators.arithmetic.{Addition, Subtraction}

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{ColumnExpr, ColumnLiteral, DateRule, ScarletFailure}

/**
 * A date literal, a timestamp literal, a time literal, and the one interval folded onto a date.
 *
 * A `YYYY-MM-DD` literal is an int32 day count. Compared with an int64 column it is midnight
 * seconds. A timestamp literal is int64 seconds; a fraction is a timestamp microsecond count.
 * Compared with a date column a date literal is a day count and a timestamp is its midnight
 * microseconds; compared with a timestamp column a date is midnight microseconds and a timestamp
 * is microseconds. A `HH:MM:SS[.ffffff]` literal is a time microsecond count beside a time column.
 * A month or a year shifts the calendar month, clamping the day to the target month's last day, as
 * DuckDB does. An hour, minute, or second interval on a date or a timestamp shifts the
 * microseconds, and a day interval on a timestamp keeps its time of day. A day interval adds or
 * subtracts days, including a zero count. Anything else is absent, so the caller keeps its old
 * refusal.
 */
private[sql] object SqlDate:

  private val SecondsPerDay = 86400L

  private val MicrosPerDay = 86_400_000_000L

  private val MicrosPerSecond = 1_000_000L

  /** Day count, midnight seconds, or a temporal literal for a comparison of kind `kind`. */
  private[sql] def literal(expr: Expression, kind: ColumnKind): Option[ColumnLiteral] =
    read(expr) match
      case Found.Absent => None
      case bad: Found.Bad => refusal(bad)
      case Found.Day(day) => forKind(day, kind)
      case Found.Stamp(micros) => forStamp(micros, kind)
      case Found.Time(micros) => forTime(micros, kind)

  /**
   * One constant. A date is int32. A timestamp is int64 seconds, even when the seconds fit in an
   * int; a fraction, which has no seconds form, is a timestamp microsecond count.
   */
  private[sql] def constant(expr: Expression): Option[ColumnLiteral] =
    read(expr) match
      case Found.Absent => None
      case bad: Found.Bad => refusal(bad)
      case Found.Day(day) => Some(ColumnLiteral.Int32(day))
      case Found.Stamp(micros) =>
        if micros % MicrosPerSecond == 0L then Some(ColumnLiteral.Int64(micros / MicrosPerSecond))
        else Some(ColumnLiteral.Timestamp(micros))
      case Found.Time(micros) => Some(ColumnLiteral.Time(micros))

  /** Bind that constant, or none when `expr` is not a date. A malformed date throws. */
  private[sql] def bindLiteral(
      expr: Expression,
      frame: SqlConvert.Frame,
  ): Option[(SqlConvert.Frame, Int)] =
    constant(expr).map(value => frame.bind(ColumnExpr.Lit(value)))

  /** True when `expr` folds to a date, timestamp, or time. A malformed temporal throws. */
  private[sql] def binds(expr: Expression): Boolean =
    folds(expr, _ => true)

  /** True when `expr` folds to a time. A malformed temporal throws. */
  private[sql] def bindsTime(expr: Expression): Boolean =
    folds(
      expr,
      _ match
        case Found.Time(_) => true
        case _ => false,
    )

  private def folds(expr: Expression, accept: Found => Boolean): Boolean =
    read(expr) match
      case bad: Found.Bad => refusal(bad)
      case Found.Absent => false
      case found => accept(found)

  private def forKind(day: Int, kind: ColumnKind): Option[ColumnLiteral] =
    kind match
      case ColumnKind.Int32 => Some(ColumnLiteral.Int32(day))
      case ColumnKind.Int64 => Some(ColumnLiteral.Int64(day.toLong * SecondsPerDay))
      case ColumnKind.Date => Some(ColumnLiteral.Date(day))
      case ColumnKind.Timestamp => Some(ColumnLiteral.Timestamp(day.toLong * MicrosPerDay))
      case _ => None

  /**
   * Midnight seconds for an int64 column and microseconds for a timestamp column. A fraction has
   * no seconds form, so it stays unmatched beside anything but a timestamp column.
   */
  private def forTime(micros: Long, kind: ColumnKind): Option[ColumnLiteral] =
    kind match
      case ColumnKind.Time => Some(ColumnLiteral.Time(micros))
      case _ => None

  private def forStamp(micros: Long, kind: ColumnKind): Option[ColumnLiteral] =
    if micros % MicrosPerSecond != 0L then
      kind match
        case ColumnKind.Timestamp => Some(ColumnLiteral.Timestamp(micros))
        case _ => None
    else
      kind match
        case ColumnKind.Int64 => Some(ColumnLiteral.Int64(micros / MicrosPerSecond))
        case ColumnKind.Timestamp => Some(ColumnLiteral.Timestamp(micros))
        case _ => None

  private def read(expr: Expression): Found =
    SqlConvert.unwrap(expr) match
      case value: StringValue =>
        val text = value.getValue
        if text == null then Found.Absent else looseText(text)
      case cast: CastExpression if cast.isDate =>
        textOf(cast) match
          case Some(text) => dayText(text)
          case None => Found.Absent
      case cast: CastExpression if cast.isTimeStamp =>
        textOf(cast) match
          case Some(text) => stampText(text)
          case None => Found.Absent
      case cast: CastExpression if cast.isTime =>
        textOf(cast) match
          case Some(text) => timeText(text)
          case None => Found.Absent
      case add: Addition => shift(add.getLeftExpression, add.getRightExpression, subtract = false)
      case sub: Subtraction =>
        shift(sub.getLeftExpression, sub.getRightExpression, subtract = true)
      case _ => Found.Absent

  private def textOf(cast: CastExpression): Option[String] =
    val left = cast.getLeftExpression
    if left == null then None
    else
      left match
        case value: StringValue =>
          val text = value.getValue
          if text == null then None else Some(text)
        case _ => None

  private def looseText(text: String): Found =
    if text.length == 10 then dayText(text)
    else
      DateRule.parseMicros(text) match
        case Some(micros) => Found.Stamp(micros)
        case None =>
          DateRule.parseTime(text) match
            case Some(micros) => Found.Time(micros)
            case None if text.indexOf('-') >= 0 =>
              Found.Bad(s"$text is not a date", unsupported = false)
            case None if text.indexOf(':') >= 0 =>
              Found.Bad(s"$text is not a time", unsupported = false)
            case None => Found.Absent

  private def dayText(text: String): Found =
    parsed(text, DateRule.parseDay(text), "date", Found.Day.apply)

  private def stampText(text: String): Found =
    parsed(text, DateRule.parseMicros(text), "date", Found.Stamp.apply)

  private def timeText(text: String): Found =
    parsed(text, DateRule.parseTime(text), "time", Found.Time.apply)

  private def parsed[A](text: String, value: Option[A], label: String, found: A => Found): Found =
    value match
      case Some(parsed) => found(parsed)
      case None => Found.Bad(s"$text is not a $label", unsupported = false)

  private def shift(left: Expression, right: Expression, subtract: Boolean): Found =
    if left == null || right == null then Found.Absent
    else
      SqlConvert.unwrap(right) match
        case interval: IntervalExpression =>
          read(left) match
            case Found.Day(day) => applyInterval(day, interval, subtract)
            case Found.Stamp(micros) => applyIntervalStamp(micros, interval, subtract)
            case Found.Time(_) =>
              Found.Bad("that interval is not supported", unsupported = true)
            case other => other
        case _ =>
          read(left) match
            case bad: Found.Bad => bad
            case _ => Found.Absent

  private def applyInterval(day: Int, interval: IntervalExpression, subtract: Boolean): Found =
    intervalCount(interval) match
      case None => Found.Bad("that interval is not supported", unsupported = true)
      case Some((count, kind)) => step(day, count, kind, subtract)

  private def applyIntervalStamp(
      micros: Long,
      interval: IntervalExpression,
      subtract: Boolean,
  ): Found =
    intervalCount(interval) match
      case None => Found.Bad("that interval is not supported", unsupported = true)
      case Some((count, kind)) => stepStamp(micros, count, kind, subtract)

  /**
   * A count and a unit from an interval. `interval 1 day` and `interval '1' day` carry the unit in
   * the kind; DuckDB's `interval '1 hour'` carries it inside the quoted parameter, with no kind. A
   * zero count only counts for days, as before.
   */
  private def intervalCount(interval: IntervalExpression): Option[(Int, String)] =
    val parameter = interval.getParameter
    val kind = interval.getIntervalType
    if parameter == null then None
    else if kind != null then countOf(parameter, kind).map(count => (count, kind))
    else
      val text = unquoted(parameter).split("\\s+").toVector
      text match
        case Vector(digits, unit)
            if digits.nonEmpty && digits.length <= 4 &&
              digits.forall(ch => ch >= '0' && ch <= '9') =>
          val value = Integer.parseInt(digits)
          val dayKind = unit.equalsIgnoreCase("day") || unit.equalsIgnoreCase("days")
          if value == 0 && !dayKind then None else Some((value, unit))
        case _ => None

  private def step(day: Int, count: Int, kind: String, subtract: Boolean): Found =
    kind.toLowerCase(Locale.ENGLISH) match
      case "day" | "days" if subtract => Found.Day(DateRule.minusDays(day, count))
      case "day" | "days" => Found.Day(DateRule.minusDays(day, -count))
      case "month" | "months" => shiftMonths(day, if subtract then -count else count)
      case "year" | "years" =>
        shiftMonths(day, if subtract then -count * 12 else count * 12)
      case "hour" | "hours" | "minute" | "minutes" | "second" | "seconds" =>
        Found.Stamp(day.toLong * MicrosPerDay + signed(count, unitMicros(kind), subtract))
      case _ => Found.Bad("that interval is not supported", unsupported = true)

  private def signed(count: Int, unitMicros: Long, subtract: Boolean): Long =
    if subtract then -count.toLong * unitMicros else count.toLong * unitMicros

  private def unitMicros(kind: String): Long =
    kind.toLowerCase(Locale.ENGLISH) match
      case "hour" | "hours" => 3600L * MicrosPerSecond
      case "minute" | "minutes" => 60L * MicrosPerSecond
      case _ => MicrosPerSecond

  /**
   * Shift a day count by signed months, clamping the day to the target month's last day, as DuckDB
   * does: `2024-01-31 + interval 1 month` is `2024-02-29`, and `2024-03-31 - interval 1 month` is
   * `2024-02-29`.
   */
  private def shiftMonths(day: Int, months: Int): Found =
    val total = DateRule.yearOfDay(day) * 12 + (DateRule.monthOfDay(day) - 1) + months
    val year = Math.floorDiv(total, 12)
    val month = Math.floorMod(total, 12) + 1
    val first = DateRule.dayOf(year, month, 1)
    first match
      case None => Found.Bad("that interval is not supported", unsupported = true)
      case Some(firstDay) =>
        val lastDayOfMonth = DateRule.dayOfMonth(DateRule.lastDayOf(firstDay))
        val clamped = Math.min(DateRule.dayOfMonth(day), lastDayOfMonth)
        DateRule.dayOf(year, month, clamped) match
          case Some(next) => Found.Day(next)
          case None => Found.Bad("that interval is not supported", unsupported = true)

  private def stepStamp(micros: Long, count: Int, kind: String, subtract: Boolean): Found =
    kind.toLowerCase(Locale.ENGLISH) match
      case "day" | "days" => Found.Stamp(micros + signed(count, MicrosPerDay, subtract))
      case "hour" | "hours" | "minute" | "minutes" | "second" | "seconds" =>
        Found.Stamp(micros + signed(count, unitMicros(kind), subtract))
      case "month" | "months" =>
        shiftStampMonths(micros, if subtract then -count else count)
      case "year" | "years" =>
        shiftStampMonths(micros, if subtract then -count * 12 else count * 12)
      case _ => Found.Bad("that interval is not supported", unsupported = true)

  /** Shift the day part of a timestamp by signed months, keeping its time of day. */
  private def shiftStampMonths(micros: Long, months: Int): Found =
    val day = DateRule.floorDay(micros)
    shiftMonths(day, months) match
      case found @ Found.Bad(_, _) => found
      case Found.Day(next) =>
        Found.Stamp(next.toLong * MicrosPerDay + (micros - day.toLong * MicrosPerDay))
      case other => other

  private def countOf(parameter: String, kind: String): Option[Int] =
    val text = unquoted(parameter)
    val digits = text.nonEmpty && text.length <= 4 && text.forall(ch => ch >= '0' && ch <= '9')
    if !digits then None
    else
      val value = Integer.parseInt(text)
      val dayKind = kind != null && (kind.equalsIgnoreCase("day") || kind.equalsIgnoreCase("days"))
      if value == 0 && !dayKind then None else Some(value)

  private def unquoted(parameter: String): String =
    if parameter.length >= 2 && parameter.charAt(0) == '\'' &&
      parameter.charAt(parameter.length - 1) == '\''
    then parameter.substring(1, parameter.length - 1)
    else parameter

  private def refusal(bad: Found.Bad): Nothing =
    if bad.unsupported then throw ScarletFailure.unsupported(bad.message)
    else throw ScarletFailure.user(bad.message)

  private enum Found:
    case Day(day: Int)
    case Stamp(micros: Long)
    case Time(micros: Long)
    case Absent
    case Bad(message: String, unsupported: Boolean)
