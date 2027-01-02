package com.ewoodbury.scarlet.sql.internal

import java.util.Locale

import net.sf.jsqlparser.expression.*
import net.sf.jsqlparser.expression.operators.arithmetic.{Addition, Subtraction}

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{
  ColumnExpr,
  ColumnLiteral,
  CompareOp,
  DateRule,
  ScarletFailure,
}

/**
 * A date literal, a timestamp literal, a time literal, and the one interval folded onto a date.
 *
 * On its own a literal has its own kind. Compared with an int32 column a date is its day count,
 * and with an int64 column it is midnight seconds, as a whole timestamp is seconds. Compared with
 * a date column a date literal is a day count and a timestamp is its midnight microseconds;
 * compared with a timestamp column a date is midnight microseconds and a timestamp is
 * microseconds. A `HH:MM:SS[.ffffff]` literal is a time microsecond count beside a time column. A
 * month or a year shifts the calendar month, clamping the day to the target month's last day, as
 * DuckDB does. An hour, minute, or second interval on a date or a timestamp shifts the
 * microseconds, and a day interval on a timestamp keeps its time of day. A day interval adds or
 * subtracts days, including a zero count. Anything else is absent, so the caller keeps its old
 * refusal.
 */
private[sql] object SqlDate:

  /** `EPOCH`, `EPOCH_MS`, and `TO_TIMESTAMP` bind here, as date functions. */
  private[sql] def mentioned(function: Function): Boolean =
    SqlString.named(function.getName, "epoch") ||
      SqlString.named(function.getName, "epoch_ms") ||
      SqlString.named(function.getName, "to_timestamp")

  private[sql] def bind(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    SqlConvert.scalarFunction(function)
    val name = function.getName
    if SqlString.named(name, "to_timestamp") then toTimestampOf(function, frame)
    else if SqlString.named(name, "epoch") then epochOf(function, frame, millis = false)
    else epochOf(function, frame, millis = true)

  /** `EPOCH` as a double of seconds, or `EPOCH_MS` as a long of milliseconds. */
  private def epochOf(
      function: Function,
      frame: SqlConvert.Frame,
      millis: Boolean,
  ): (SqlConvert.Frame, Int) =
    nullResult(function) match
      case Some(kind) => SqlParams.nullColumn(kind, frame)
      case None =>
        val (placed, ordinal) = SqlExpr.side(argument(function), frame)
        SqlConvert.kindAt(placed, ordinal) match
          case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Date | ColumnKind.Timestamp =>
            val (microsFrame, micros) = placed.bind(ColumnExpr.MicrosOf(ordinal))
            if millis then
              // DuckDB rounds epoch_ms to the nearest millisecond, half away from zero, so
              // nudge the microsecond count by half a millisecond before the truncating
              // division by 1000, in the direction of the sign.
              val (zeroFrame, zero) =
                microsFrame.bind(ColumnExpr.Lit(ColumnLiteral.Int64(0L)))
              val (condFrame, cond) =
                zeroFrame.bind(ColumnExpr.Compare(CompareOp.Ge, micros, zero))
              val (halfFrame, half) =
                condFrame.bind(ColumnExpr.Lit(ColumnLiteral.Int64(500L)))
              val (upFrame, up) = halfFrame.bind(ColumnExpr.Add(micros, half))
              val (downFrame, down) = upFrame.bind(ColumnExpr.Sub(micros, half))
              val (chosenFrame, chosen) =
                downFrame.bind(ColumnExpr.Case(cond, Some(up), Some(down)))
              val (divisorFrame, divisor) =
                chosenFrame.bind(ColumnExpr.Lit(ColumnLiteral.Int64(1_000L)))
              divisorFrame.bind(ColumnExpr.Div(chosen, divisor))
            else
              val (castFrame, seconds) =
                microsFrame.bind(ColumnExpr.Cast(micros, ColumnKind.Float64))
              val (divisorFrame, divisor) =
                castFrame.bind(ColumnExpr.Lit(ColumnLiteral.Float64(1_000_000.0)))
              divisorFrame.bind(ColumnExpr.Div(seconds, divisor))
          case other =>
            throw ScarletFailure.unsupported(s"${function.getName} of $other is not supported")

  /** `TO_TIMESTAMP` of seconds after the epoch, as a timestamp. */
  private def toTimestampOf(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    nullResult(function) match
      case Some(kind) => SqlParams.nullColumn(kind, frame)
      case None =>
        val (placed, ordinal) = SqlExpr.side(argument(function), frame)
        SqlConvert.kindAt(placed, ordinal) match
          case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float32 | ColumnKind.Float64 =>
            placed.bind(ColumnExpr.ToTimestamp(ordinal))
          case ColumnKind.Decimal(_, _) =>
            val (casted, seconds) = placed.bind(ColumnExpr.Cast(ordinal, ColumnKind.Float64))
            casted.bind(ColumnExpr.ToTimestamp(seconds))
          case other =>
            throw ScarletFailure.unsupported(s"${function.getName} of $other is not supported")

  /** The result kind when the single argument is the null literal, else none. */
  private def nullResult(function: Function): Option[ColumnKind] =
    SqlConvert.arguments(function) match
      case List(only) if SqlString.isNull(only) =>
        if SqlString.named(function.getName, "epoch") then Some(ColumnKind.Float64)
        else if SqlString.named(function.getName, "epoch_ms") then Some(ColumnKind.Int64)
        else Some(ColumnKind.Timestamp)
      case _ => None

  private def argument(function: Function): Expression =
    SqlConvert.arguments(function) match
      case List(only) => only
      case _ => SqlConvert.unsupported(function)

  private val SecondsPerDay = 86400L

  private val MicrosPerDay = 86_400_000_000L

  private val MicrosPerSecond = 1_000_000L

  /** Day count, midnight seconds, or a temporal literal for a comparison of kind `kind`. */
  private[sql] def literal(expr: Expression, kind: ColumnKind): Option[ColumnLiteral] =
    read(expr, promote = false) match
      case Found.Absent => None
      case bad: Found.Bad => refusal(bad)
      case Found.Day(day) => forKind(day, kind)
      case Found.Stamp(micros) => forStamp(micros, kind)
      case Found.Time(micros) => forTime(micros, kind)

  /**
   * One constant, of its own kind: a date, a timestamp, or a time.
   */
  private[sql] def constant(expr: Expression, promote: Boolean = false): Option[ColumnLiteral] =
    read(expr, promote) match
      case Found.Absent => None
      case bad: Found.Bad => refusal(bad)
      case Found.Day(day) => Some(ColumnLiteral.Date(day))
      case Found.Stamp(micros) => Some(ColumnLiteral.Timestamp(micros))
      case Found.Time(micros) => Some(ColumnLiteral.Time(micros))

  /** Bind that constant, or none when `expr` is not a date. A malformed date throws. */
  private[sql] def bindLiteral(
      expr: Expression,
      frame: SqlConvert.Frame,
      promote: Boolean = false,
  ): Option[(SqlConvert.Frame, Int)] =
    SqlConvert.unwrap(expr) match
      case cast: CastExpression if cast.isTimeStamp =>
        val left = cast.getLeftExpression
        val dateCast = left != null && (SqlConvert.unwrap(left) match
          case inner: CastExpression => inner.isDate
          case _ => false)
        if dateCast then
          read(cast, promote) match
            case Found.Absent => None
            case bad: Found.Bad => refusal(bad)
            case Found.Day(day) =>
              Some(frame.bind(ColumnExpr.Lit(ColumnLiteral.Timestamp(day.toLong * MicrosPerDay))))
            case Found.Stamp(micros) =>
              Some(frame.bind(ColumnExpr.Lit(ColumnLiteral.Timestamp(micros))))
            case Found.Time(_) => None
        else constant(expr, promote).map(value => frame.bind(ColumnExpr.Lit(value)))
      case _ => constant(expr, promote).map(value => frame.bind(ColumnExpr.Lit(value)))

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
    read(expr, promote = false) match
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

  private def read(expr: Expression, promote: Boolean): Found =
    SqlConvert.unwrap(expr) match
      case value: StringValue =>
        val text = value.getValue
        if text == null then Found.Absent else looseText(text)
      case cast: CastExpression if cast.isDate =>
        textOf(cast) match
          case Some(text) => parsed(text, DateRule.parseDateText(text), "date", Found.Day.apply)
          case None => Found.Absent
      case cast: CastExpression if cast.isTimeStamp =>
        textOf(cast) match
          case Some(text) => stampText(text)
          case None => dateStampOf(cast.getLeftExpression)
      case cast: CastExpression if cast.isTime =>
        textOf(cast) match
          case Some(text) => timeText(text)
          case None => Found.Absent
      case add: Addition =>
        shift(add.getLeftExpression, add.getRightExpression, subtract = false, promote)
      case sub: Subtraction =>
        shift(sub.getLeftExpression, sub.getRightExpression, subtract = true, promote)
      case _ => Found.Absent

  /** A DATE cast inside a TIMESTAMP cast becomes midnight microseconds. */
  private def dateStampOf(left: Expression): Found =
    if left == null then Found.Absent
    else
      SqlConvert.unwrap(left) match
        case inner: CastExpression if inner.isDate =>
          read(inner, promote = false) match
            case Found.Day(day) => Found.Stamp(day.toLong * MicrosPerDay)
            case other => other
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

  private def shift(
      left: Expression,
      right: Expression,
      subtract: Boolean,
      promote: Boolean,
  ): Found =
    if left == null || right == null then Found.Absent
    else
      SqlConvert.unwrap(right) match
        case interval: IntervalExpression =>
          read(left, promote) match
            case Found.Day(day) => applyInterval(day, interval, subtract, promote)
            case Found.Stamp(micros) => applyIntervalStamp(micros, interval, subtract)
            case Found.Time(_) =>
              Found.Bad("that interval is not supported", unsupported = true)
            case other => other
        case _ =>
          read(left, promote) match
            case bad: Found.Bad => bad
            case _ => Found.Absent

  private def applyInterval(
      day: Int,
      interval: IntervalExpression,
      subtract: Boolean,
      promote: Boolean,
  ): Found =
    intervalCount(interval) match
      case None => Found.Bad("that interval is not supported", unsupported = true)
      case Some((count, kind)) => step(day, count, kind, subtract, promote)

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
   * zero count counts for every unit.
   */
  private def intervalCount(interval: IntervalExpression): Option[(Int, String)] =
    val parameter = interval.getParameter
    val kind = interval.getIntervalType
    if parameter == null then None
    else if kind != null then countOf(parameter).map(count => (count, kind))
    else
      val text = unquoted(parameter).split("\\s+").toVector
      text match
        case Vector(digits, unit)
            if digits.nonEmpty && digits.length <= 4 &&
              digits.forall(ch => ch >= '0' && ch <= '9') =>
          val value = Integer.parseInt(digits)
          Some((value, unit))
        case _ => None

  private def step(
      day: Int,
      count: Int,
      kind: String,
      subtract: Boolean,
      promote: Boolean,
  ): Found =
    // DuckDB returns a timestamp for a date plus a nonzero interval, at midnight. Only a
    // no-FROM result promotes; a comparison, a BETWEEN bound, a group key or a select from a
    // table keeps the date, and a zero interval stays a date.
    kind.toLowerCase(Locale.ENGLISH) match
      case "day" | "days" =>
        if promote && count != 0 then
          Found.Stamp(day.toLong * MicrosPerDay + signed(count, MicrosPerDay, subtract))
        else Found.Day(DateRule.minusDays(day, if subtract then count else -count))
      case "month" | "months" =>
        val shifted = shiftMonths(day, if subtract then -count else count)
        if promote && count != 0 then stampOfDay(shifted) else shifted
      case "year" | "years" =>
        val shifted = shiftMonths(day, if subtract then -count * 12 else count * 12)
        if promote && count != 0 then stampOfDay(shifted) else shifted
      case "hour" | "hours" | "minute" | "minutes" | "second" | "seconds" =>
        Found.Stamp(day.toLong * MicrosPerDay + signed(count, unitMicros(kind), subtract))
      case _ => Found.Bad("that interval is not supported", unsupported = true)

  private def stampOfDay(found: Found): Found =
    found match
      case Found.Day(next) => Found.Stamp(next.toLong * MicrosPerDay)
      case other => other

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

  private def countOf(parameter: String): Option[Int] =
    val text = unquoted(parameter)
    val digits = text.nonEmpty && text.length <= 4 && text.forall(ch => ch >= '0' && ch <= '9')
    if digits then Some(Integer.parseInt(text)) else None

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
