package com.ewoodbury.scarlet.sql

import java.util.Locale

import net.sf.jsqlparser.expression.*
import net.sf.jsqlparser.expression.operators.arithmetic.{Addition, Subtraction}

import com.ewoodbury.scarlet.core.*

/**
 * A date literal, a timestamp literal, and the one interval folded onto a date.
 *
 * A `YYYY-MM-DD` literal is an int32 day count. Compared with an int64 column it is midnight
 * seconds. A timestamp literal is int64 seconds. A month or a year is [[DateRule.plusMonth]]
 * repeated, and only from the first of a month. A day interval subtracts with
 * [[DateRule.minusDays]]. Anything else is absent, so the caller keeps its old refusal.
 */
private[sql] object SqlDate:

  private val SecondsPerDay = 86400L

  /** Day count or midnight seconds for a comparison of kind `kind`. */
  private[sql] def literal(expr: Expression, kind: ColumnKind): Option[ColumnLiteral] =
    read(expr) match
      case Found.Absent => None
      case Found.Bad(message) => throw new IllegalArgumentException(message)
      case Found.Day(day) => forKind(day, kind)
      case Found.Stamp(epoch) =>
        kind match
          case ColumnKind.Int64 => Some(ColumnLiteral.Int64(epoch))
          case _ => None

  /** One constant. A date is int32. A timestamp is int64, even when the seconds fit in an int. */
  private[sql] def constant(expr: Expression): Option[ColumnLiteral] =
    read(expr) match
      case Found.Absent => None
      case Found.Bad(message) => throw new IllegalArgumentException(message)
      case Found.Day(day) => Some(ColumnLiteral.Int32(day))
      case Found.Stamp(epoch) => Some(ColumnLiteral.Int64(epoch))

  /** Bind that constant, or none when `expr` is not a date. A malformed date throws. */
  private[sql] def bindLiteral(
      expr: Expression,
      frame: SqlConvert.Frame,
  ): Option[(SqlConvert.Frame, Int)] =
    constant(expr).map(value => frame.bind(ColumnExpr.Lit(value)))

  /** True when `expr` folds to a date or a timestamp. A malformed date throws. */
  private[sql] def binds(expr: Expression): Boolean =
    read(expr) match
      case Found.Day(_) | Found.Stamp(_) => true
      case Found.Absent => false
      case Found.Bad(message) => throw new IllegalArgumentException(message)

  private def forKind(day: Int, kind: ColumnKind): Option[ColumnLiteral] =
    kind match
      case ColumnKind.Int32 => Some(ColumnLiteral.Int32(day))
      case ColumnKind.Int64 => Some(ColumnLiteral.Int64(day.toLong * SecondsPerDay))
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
      DateRule.parseEpoch(text) match
        case Some(epoch) => Found.Stamp(epoch)
        case None if text.indexOf('-') >= 0 => Found.Bad(s"$text is not a date")
        case None => Found.Absent

  private def dayText(text: String): Found =
    DateRule.parseDay(text) match
      case Some(day) => Found.Day(day)
      case None => Found.Bad(s"$text is not a date")

  private def stampText(text: String): Found =
    DateRule.parseEpoch(text) match
      case Some(epoch) => Found.Stamp(epoch)
      case None => Found.Bad(s"$text is not a date")

  private def shift(left: Expression, right: Expression, subtract: Boolean): Found =
    if left == null || right == null then Found.Absent
    else
      SqlConvert.unwrap(right) match
        case interval: IntervalExpression =>
          read(left) match
            case Found.Day(day) => applyInterval(day, interval, subtract)
            case Found.Stamp(_) => Found.Bad("that interval is not supported")
            case other => other
        case _ =>
          read(left) match
            case bad: Found.Bad => bad
            case _ => Found.Absent

  private def applyInterval(day: Int, interval: IntervalExpression, subtract: Boolean): Found =
    val parameter = interval.getParameter
    val kind = interval.getIntervalType
    if parameter == null || kind == null then Found.Bad("that interval is not supported")
    else
      countOf(parameter) match
        case None => Found.Bad("that interval is not supported")
        case Some(count) => step(day, count, kind, subtract)

  private def step(day: Int, count: Int, kind: String, subtract: Boolean): Found =
    kind.toLowerCase(Locale.ENGLISH) match
      case "day" if subtract => Found.Day(DateRule.minusDays(day, count))
      case "month" if !subtract => plusMonths(day, count)
      case "year" if !subtract => plusMonths(day, count * 12)
      case _ => Found.Bad("that interval is not supported")

  /** `count` calls of [[DateRule.plusMonth]]. None unless every step starts on the 1st. */
  private def plusMonths(day: Int, count: Int): Found =
    val stepped = (1 to count).foldLeft(Option(day)) { (current, _) =>
      current.flatMap(DateRule.plusMonth)
    }
    stepped match
      case Some(next) => Found.Day(next)
      case None => Found.Bad("a month interval needs the first of the month")

  private def countOf(parameter: String): Option[Int] =
    val text = unquoted(parameter)
    val digits = text.nonEmpty && text.length <= 4 && text.forall(ch => ch >= '0' && ch <= '9')
    if !digits then None
    else
      val value = Integer.parseInt(text)
      if value <= 0 then None else Some(value)

  private def unquoted(parameter: String): String =
    if parameter.length >= 2 && parameter.charAt(0) == '\'' &&
      parameter.charAt(parameter.length - 1) == '\''
    then parameter.substring(1, parameter.length - 1)
    else parameter

  private enum Found:
    case Day(day: Int)
    case Stamp(epoch: Long)
    case Absent
    case Bad(message: String)
