package com.ewoodbury.scarlet.sql

import net.sf.jsqlparser.expression.Function

import com.ewoodbury.scarlet.core.*

/**
 * `CONTAINS` of two UTF-8 strings.
 *
 * The match is case-sensitive. An empty needle is true. A wildcard character is literal. A null
 * side is null, including a NullValue argument. A non-string argument names the kind.
 */
private[sql] object SqlContains:

  def mentioned(function: Function): Boolean =
    val name = function.getName
    name != null && SqlString.named(name, "contains")

  def bind(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    if function.isDistinct || function.isUnique || !mentioned(function) then
      SqlConvert.unsupported(function)
    SqlConvert.arguments(function) match
      case List(source, needle) if SqlString.isNull(source) || SqlString.isNull(needle) =>
        nullBool(frame)
      case List(source, needle) =>
        val (placed, ordinal) = SqlString.sideText(source, frame)
        val (affixed, at) = SqlString.sideText(needle, placed)
        (SqlConvert.kindAt(placed, ordinal), SqlConvert.kindAt(affixed, at)) match
          case (ColumnKind.Utf8, ColumnKind.Utf8) =>
            affixed.bind(ColumnExpr.Contains(ordinal, at))
          case (other, ColumnKind.Utf8) =>
            throw new IllegalArgumentException(s"contains of $other is not supported")
          case (_, other) =>
            throw new IllegalArgumentException(s"contains of $other is not supported")
      case _ => SqlConvert.unsupported(function)

  private def nullBool(frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    val (flagFrame, flag) = frame.bind(ColumnExpr.Lit(ColumnLiteral.Bool(true)))
    val (falseFrame, falsy) = flagFrame.bind(ColumnExpr.Lit(ColumnLiteral.Bool(false)))
    falseFrame.bind(ColumnExpr.Case(flag, None, Some(falsy)))
