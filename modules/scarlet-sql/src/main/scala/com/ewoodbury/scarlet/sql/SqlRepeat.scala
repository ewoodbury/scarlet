package com.ewoodbury.scarlet.sql

import net.sf.jsqlparser.expression.{Expression, Function, NullValue}

import com.ewoodbury.scarlet.core.*

/**
 * `REPEAT` of a UTF-8 string and an integer count.
 *
 * A positive count concatenates that many copies. A non-positive count is empty. A result longer
 * than `Int.MaxValue` UTF-16 units names the count. A null string or a null count is null. A
 * non-string or a non-integer count names the kind.
 */
private[sql] object SqlRepeat:

  def mentioned(function: Function): Boolean =
    val name = function.getName
    name != null && named(name, "repeat")

  def bind(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    if function.isDistinct || function.isUnique || !mentioned(function) then
      SqlConvert.unsupported(function)
    SqlConvert.arguments(function) match
      case List(source, count) if isNull(source) || isNull(count) => SqlString.nullText(frame)
      case List(source, count) =>
        val (placed, ordinal) = SqlString.sideText(source, frame)
        val (counted, at) = SqlExpr.side(count, placed)
        (SqlConvert.kindAt(placed, ordinal), SqlConvert.kindAt(counted, at)) match
          case (ColumnKind.Utf8, ColumnKind.Int32 | ColumnKind.Int64) =>
            counted.bind(ColumnExpr.Repeat(ordinal, at))
          case (ColumnKind.Utf8, other) =>
            throw new IllegalArgumentException(s"repeat count of $other is not supported")
          case (other, _) =>
            throw new IllegalArgumentException(s"repeat of $other is not supported")
      case _ => SqlConvert.unsupported(function)

  private def isNull(expr: Expression): Boolean =
    SqlConvert.unwrap(expr) match
      case _: NullValue => true
      case _ => false

  private def named(name: String, expected: String): Boolean =
    name != null && name.equalsIgnoreCase(expected)
