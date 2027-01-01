package com.ewoodbury.scarlet.sql.internal

import net.sf.jsqlparser.expression.operators.arithmetic.{Addition, Subtraction}

import com.ewoodbury.scarlet.core.ColumnKind
import com.ewoodbury.scarlet.core.internal.{ColumnExpr, ColumnLiteral}

/**
 * `+` and `-` of two expressions. A date plus or minus a whole number is the date that many days
 * later or earlier, and a date minus a date is the number of days between them, as in DuckDB.
 */
private[sql] object SqlDateMath:

  private val SecondsPerDay = 86400L
  private val MicrosPerSecond = 1_000_000L

  def add(expr: Addition, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    val (leftFrame, left) = SqlExpr.side(expr.getLeftExpression, frame)
    val (placed, right) = SqlExpr.side(expr.getRightExpression, leftFrame)
    (SqlConvert.kindAt(placed, left), SqlConvert.kindAt(placed, right)) match
      case (ColumnKind.Date, ColumnKind.Int32 | ColumnKind.Int64) =>
        shifted(left, right, placed, ColumnExpr.Add.apply)
      case (ColumnKind.Int32 | ColumnKind.Int64, ColumnKind.Date) =>
        shifted(right, left, placed, ColumnExpr.Add.apply)
      case _ => placed.bind(ColumnExpr.Add(left, right))

  def subtract(expr: Subtraction, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    val (leftFrame, left) = SqlExpr.side(expr.getLeftExpression, frame)
    val (placed, right) = SqlExpr.side(expr.getRightExpression, leftFrame)
    (SqlConvert.kindAt(placed, left), SqlConvert.kindAt(placed, right)) match
      case (ColumnKind.Date, ColumnKind.Int32 | ColumnKind.Int64) =>
        shifted(left, right, placed, ColumnExpr.Sub.apply)
      case (ColumnKind.Date, ColumnKind.Date) =>
        val (leftSeconds, from) = seconds(left, placed)
        val (rightSeconds, until) = seconds(right, leftSeconds)
        val (apart, difference) = rightSeconds.bind(ColumnExpr.Sub(from, until))
        val (dayFrame, day) = number(SecondsPerDay, apart)
        dayFrame.bind(ColumnExpr.Div(difference, day))
      case _ => placed.bind(ColumnExpr.Sub(left, right))

  /** `date` moved by `days`, through the seconds since 1970. */
  private def shifted(
      date: Int,
      days: Int,
      frame: SqlConvert.Frame,
      op: (Int, Int) => ColumnExpr,
  ): (SqlConvert.Frame, Int) =
    val (dateFrame, start) = seconds(date, frame)
    val (dayFrame, day) = number(SecondsPerDay, dateFrame)
    val (stepFrame, step) = dayFrame.bind(ColumnExpr.Mul(days, day))
    val (sumFrame, sum) = stepFrame.bind(op(start, step))
    val (stampFrame, stamp) = sumFrame.bind(ColumnExpr.ToTimestamp(sum))
    stampFrame.bind(ColumnExpr.Cast(stamp, ColumnKind.Date))

  private def seconds(date: Int, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    val (microsFrame, micros) = frame.bind(ColumnExpr.MicrosOf(date))
    val (secondFrame, second) = number(MicrosPerSecond, microsFrame)
    secondFrame.bind(ColumnExpr.Div(micros, second))

  private def number(value: Long, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    frame.bind(ColumnExpr.Lit(ColumnLiteral.Int64(value)))
