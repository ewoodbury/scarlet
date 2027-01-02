package com.ewoodbury.scarlet.sql.internal

import java.util.Locale

import net.sf.jsqlparser.expression.operators.arithmetic.{Addition, Subtraction}
import net.sf.jsqlparser.expression.{Expression, IntervalExpression}

import com.ewoodbury.scarlet.core.ColumnKind
import com.ewoodbury.scarlet.core.internal.{ColumnExpr, DateUnits, ScarletFailure}

/**
 * A date or timestamp column plus or minus one literal interval.
 *
 * The result is a timestamp. A calendar unit on a date is midnight. A clock unit on a date is that
 * time of day. The count is the interval literal, not a column.
 */
private[sql] object SqlInterval:

  def bind(expr: Expression, frame: SqlConvert.Frame): Option[(SqlConvert.Frame, Int)] =
    SqlConvert.unwrap(expr) match
      case add: Addition =>
        one(add.getLeftExpression, add.getRightExpression, frame, subtract = false).orElse(
          one(add.getRightExpression, add.getLeftExpression, frame, subtract = false),
        )
      case sub: Subtraction =>
        one(sub.getLeftExpression, sub.getRightExpression, frame, subtract = true)
      case _ => None

  private def one(
      value: Expression,
      intervalExpr: Expression,
      frame: SqlConvert.Frame,
      subtract: Boolean,
  ): Option[(SqlConvert.Frame, Int)] =
    if value == null || intervalExpr == null then None
    else
      SqlConvert.unwrap(intervalExpr) match
        case interval: IntervalExpression =>
          val (count, unit) = parts(interval)
          val (placed, ordinal) = SqlExpr.side(value, frame)
          SqlConvert.kindAt(placed, ordinal) match
            case ColumnKind.Date | ColumnKind.Timestamp =>
              Some(placed.bind(ColumnExpr.DateStep(ordinal, count, unit, subtract)))
            case other =>
              throw ScarletFailure.unsupported(s"an interval of $other is not supported")
        case _ => None

  private def parts(interval: IntervalExpression): (Int, Int) =
    SqlDate.intervalCount(interval) match
      case Some((count, kind)) =>
        kind.toLowerCase(Locale.ROOT) match
          case "day" | "days" => (count, DateUnits.Day)
          case "month" | "months" => (count, DateUnits.Month)
          case "year" | "years" => (count, DateUnits.Year)
          case "hour" | "hours" => (count, DateUnits.Hour)
          case "minute" | "minutes" => (count, DateUnits.Minute)
          case "second" | "seconds" => (count, DateUnits.Second)
          case _ => throw ScarletFailure.unsupported("that interval is not supported")
      case None => throw ScarletFailure.unsupported("that interval is not supported")
