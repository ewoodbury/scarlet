package com.ewoodbury.scarlet.sql

import net.sf.jsqlparser.expression.{Expression, Function, NullValue}

import com.ewoodbury.scarlet.core.*

/**
 * `REPLACE` of three UTF-8 strings.
 *
 * Replacements are non-overlapping and left-to-right. An empty search leaves the string unchanged.
 * A null side is null. A non-string argument names the kind. `regexp_replace` stays the host path.
 */
private[sql] object SqlReplace:

  def mentioned(function: Function): Boolean =
    val name = function.getName
    name != null && named(name, "replace")

  def bind(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    if function.isDistinct || function.isUnique || !mentioned(function) then
      SqlConvert.unsupported(function)
    SqlConvert.arguments(function) match
      case List(source, from, to) if isNull(source) || isNull(from) || isNull(to) =>
        SqlString.nullText(frame)
      case List(source, from, to) =>
        val (placed, ordinal) = SqlString.sideText(source, frame)
        val (sought, search) = SqlString.sideText(from, placed)
        val (putFrame, put) = SqlString.sideText(to, sought)
        (
          SqlConvert.kindAt(placed, ordinal),
          SqlConvert.kindAt(sought, search),
          SqlConvert.kindAt(putFrame, put),
        ) match
          case (ColumnKind.Utf8, ColumnKind.Utf8, ColumnKind.Utf8) =>
            putFrame.bind(ColumnExpr.Replace(ordinal, search, put))
          case (other, ColumnKind.Utf8, ColumnKind.Utf8) =>
            throw new IllegalArgumentException(s"replace of $other is not supported")
          case (_, other, ColumnKind.Utf8) =>
            throw new IllegalArgumentException(s"replace of $other is not supported")
          case (_, _, other) =>
            throw new IllegalArgumentException(s"replace of $other is not supported")
      case _ => SqlConvert.unsupported(function)

  private def isNull(expr: Expression): Boolean =
    SqlConvert.unwrap(expr) match
      case _: NullValue => true
      case _ => false

  private def named(name: String, expected: String): Boolean =
    name != null && name.equalsIgnoreCase(expected)
