package com.ewoodbury.scarlet.sql.internal

import net.sf.jsqlparser.expression.{Function, StringValue}

import com.ewoodbury.scarlet.core.ColumnKind
import com.ewoodbury.scarlet.core.internal.{ColumnExpr, ScarletFailure}

/**
 * `DATE_DIFF` and `DATEDIFF` of a part literal and two dates. The part is `day`, `month`, or
 * `year` (case-insensitive); other parts are refused. The result is an int64 counting part
 * boundaries crossed from the first date to the second, so a second date before the first is
 * negative. A null on either side stays null.
 */
private[sql] object SqlDateDiff:

  def mentioned(function: Function): Boolean =
    SqlString.named(function.getName, "date_diff") || SqlString.named(function.getName, "datediff")

  def bind(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    SqlConvert.scalarFunction(function)
    if !mentioned(function) then SqlConvert.unsupported(function)
    SqlConvert.arguments(function) match
      case List(partExpr, startExpr, endExpr) =>
        part(partExpr) match
          case Some(code) => place(code, startExpr, endExpr, frame)
          case None => SqlConvert.unsupported(partExpr)
      case _ => SqlConvert.unsupported(function)

  private def part(expr: net.sf.jsqlparser.expression.Expression): Option[Int] =
    expr match
      case text: StringValue =>
        text.getValue.toLowerCase(java.util.Locale.ROOT) match
          case "day" => Some(0)
          case "month" => Some(1)
          case "year" => Some(2)
          case _ => None
      case _ => None

  private def place(
      part: Int,
      startExpr: net.sf.jsqlparser.expression.Expression,
      endExpr: net.sf.jsqlparser.expression.Expression,
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, Int) =
    val (started, start) = dateSide(startExpr, frame)
    val (placed, end) = dateSide(endExpr, started)
    placed.bind(ColumnExpr.DateDiff(part, start, end))

  /** A timestamp side is cast to its day; only dates and timestamps are dates here. */
  private def dateSide(
      expr: net.sf.jsqlparser.expression.Expression,
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, Int) =
    val (bound, ordinal) = bindSide(expr, frame)
    SqlConvert.kindAt(bound, ordinal) match
      case ColumnKind.Date => (bound, ordinal)
      case ColumnKind.Timestamp => bound.bind(ColumnExpr.Cast(ordinal, ColumnKind.Date))
      case other => throw ScarletFailure.unsupported(s"date_diff of $other is not supported")

  /** A date literal binds as a date here too, so `DATE '2024-01-01'` is not an int. */
  private def bindSide(
      expr: net.sf.jsqlparser.expression.Expression,
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, Int) =
    SqlDate.literal(expr, ColumnKind.Date) match
      case Some(value) => frame.bind(ColumnExpr.Lit(value))
      case None => SqlExpr.side(expr, frame)
