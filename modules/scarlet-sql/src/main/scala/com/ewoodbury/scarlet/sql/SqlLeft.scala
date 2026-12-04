package com.ewoodbury.scarlet.sql

import net.sf.jsqlparser.expression.Function

import com.ewoodbury.scarlet.core.*

/**
 * `LEFT` and `RIGHT` of a UTF-8 column and an integer count.
 *
 * The count is UTF-16 units from that end. A non-negative count longer than the string returns the
 * whole string. A negative count drops that many units from the other end, matching DuckDB. A null
 * string or a null count is null. A non-string or a non-integer count names the kind.
 */
private[sql] object SqlLeft:

  def mentioned(function: Function): Boolean =
    val name = function.getName
    name != null && (SqlString.named(name, "left") || SqlString.named(name, "right"))

  def bind(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    if function.isDistinct || function.isUnique || !mentioned(function) then
      SqlConvert.unsupported(function)
    val name = function.getName
    SqlConvert.arguments(function) match
      case List(source, count) if SqlString.isNull(source) || SqlString.isNull(count) =>
        SqlString.nullText(frame)
      case List(source, count) =>
        val (placed, ordinal) = SqlString.sideText(source, frame)
        val (counted, at) = SqlExpr.side(count, placed)
        (SqlConvert.kindAt(placed, ordinal), SqlConvert.kindAt(counted, at)) match
          case (ColumnKind.Utf8, ColumnKind.Int32 | ColumnKind.Int64) =>
            if SqlString.named(name, "left") then counted.bind(ColumnExpr.Left(ordinal, at))
            else counted.bind(ColumnExpr.Right(ordinal, at))
          case (ColumnKind.Utf8, other) =>
            throw new IllegalArgumentException(s"$name count of $other is not supported")
          case (other, _) =>
            throw new IllegalArgumentException(s"$name of $other is not supported")
      case _ => SqlConvert.unsupported(function)
