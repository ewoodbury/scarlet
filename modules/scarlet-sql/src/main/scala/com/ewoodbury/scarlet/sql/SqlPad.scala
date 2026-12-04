package com.ewoodbury.scarlet.sql

import net.sf.jsqlparser.expression.{Expression, Function, NullValue}

import com.ewoodbury.scarlet.core.*

/**
 * `LPAD` and `RPAD` of a UTF-8 string, an int width, and a UTF-8 pad.
 *
 * Width is Unicode code points, matching DuckDB. A non-positive width is empty. A longer string is
 * truncated to that many leading code points on both `LPAD` and `RPAD`. An empty pad is an error
 * only when padding is needed. A null side is null. A non-string or a non-int width names the
 * kind. A bigint width is refused, matching DuckDB.
 */
private[sql] object SqlPad:

  def mentioned(function: Function): Boolean =
    val name = function.getName
    name != null && (named(name, "lpad") || named(name, "rpad"))

  def bind(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    if function.isDistinct || function.isUnique || !mentioned(function) then
      SqlConvert.unsupported(function)
    val name = function.getName
    SqlConvert.arguments(function) match
      case List(source, width, pad) if isNull(source) || isNull(width) || isNull(pad) =>
        SqlString.nullText(frame)
      case List(source, width, pad) =>
        val (placed, ordinal) = SqlString.sideText(source, frame)
        val (sized, at) = SqlExpr.side(width, placed)
        val (filled, fill) = SqlString.sideText(pad, sized)
        (
          SqlConvert.kindAt(placed, ordinal),
          SqlConvert.kindAt(sized, at),
          SqlConvert.kindAt(filled, fill),
        ) match
          case (ColumnKind.Utf8, ColumnKind.Int32, ColumnKind.Utf8) =>
            if named(name, "lpad") then filled.bind(ColumnExpr.Lpad(ordinal, at, fill))
            else filled.bind(ColumnExpr.Rpad(ordinal, at, fill))
          case (ColumnKind.Utf8, other, ColumnKind.Utf8) =>
            throw new IllegalArgumentException(s"$name count of $other is not supported")
          case (other, _, ColumnKind.Utf8) =>
            throw new IllegalArgumentException(s"$name of $other is not supported")
          case (_, _, other) =>
            throw new IllegalArgumentException(s"$name of $other is not supported")
      case _ => SqlConvert.unsupported(function)

  private def isNull(expr: Expression): Boolean =
    SqlConvert.unwrap(expr) match
      case _: NullValue => true
      case _ => false

  private def named(name: String, expected: String): Boolean =
    name != null && name.equalsIgnoreCase(expected)
