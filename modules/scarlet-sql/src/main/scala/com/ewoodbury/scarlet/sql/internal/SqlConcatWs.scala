package com.ewoodbury.scarlet.sql.internal

import net.sf.jsqlparser.expression.{Expression, Function}

import com.ewoodbury.scarlet.core.ColumnKind
import com.ewoodbury.scarlet.core.internal.{ColumnExpr, ScarletFailure}

/**
 * `CONCAT_WS` of a UTF-8 separator and one or more values.
 *
 * A null separator is null. Null values are skipped. When every value is null the result is the
 * empty string. An empty value is kept and still takes a separator. A lone value is that string,
 * or empty if it is null, unless the separator is null. A call with only a separator returns the
 * empty string, or null when the separator is null. An int, long, decimal, bool, float, date,
 * timestamp, or time value is cast to text as a varchar cast does. A non-string separator names
 * the kind. A call with no value is unsupported.
 */
private[sql] object SqlConcatWs:

  def mentioned(function: Function): Boolean =
    val name = function.getName
    SqlString.named(name, "concat_ws")

  def bind(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    SqlConvert.scalarFunction(function)
    if !mentioned(function) then SqlConvert.unsupported(function)
    SqlConvert.arguments(function) match
      case sep :: values if values.nonEmpty =>
        if SqlString.isNull(sep) then SqlString.nullText(frame)
        else
          val present = values.filterNot(SqlString.isNull)
          val (sepFrame, sepAt) = SqlString.sideText(sep, frame)
          SqlString.requireUtf8(sepFrame, sepAt, "concat_ws")
          val (done, ords) =
            present.foldLeft((sepFrame, Vector.empty[Int])) { case ((acc, parts), expr) =>
              val (next, at) = asText(expr, acc)
              (next, parts :+ at)
            }
          done.bind(ColumnExpr.ConcatWs(sepAt, ords))
      case sep :: Nil =>
        if SqlString.isNull(sep) then SqlString.nullText(frame)
        else
          val (sepFrame, sepAt) = SqlString.sideText(sep, frame)
          SqlString.requireUtf8(sepFrame, sepAt, "concat_ws")
          sepFrame.bind(ColumnExpr.ConcatWs(sepAt, Vector.empty[Int]))
      case _ => SqlConvert.unsupported(function)

  /**
   * A `concat_ws` value: text stays text, an int, long, decimal, bool, float, date, timestamp, or
   * time is cast to text as a varchar cast does, and anything else is refused naming the kind.
   */
  private def asText(
      expr: Expression,
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, Int) =
    val (placed, ordinal) = SqlString.sideText(expr, frame)
    SqlConvert.kindAt(placed, ordinal) match
      case ColumnKind.Utf8 => (placed, ordinal)
      case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Decimal(_, _) | ColumnKind.Bool |
          ColumnKind.Float32 | ColumnKind.Float64 | ColumnKind.Date | ColumnKind.Timestamp |
          ColumnKind.Time =>
        placed.bind(ColumnExpr.Cast(ordinal, ColumnKind.Utf8))
      case other => throw ScarletFailure.unsupported(s"concat_ws of $other is not supported")
