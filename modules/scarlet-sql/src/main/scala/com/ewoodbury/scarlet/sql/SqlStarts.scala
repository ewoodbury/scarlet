package com.ewoodbury.scarlet.sql

import net.sf.jsqlparser.expression.{Expression, Function, NullValue}

import com.ewoodbury.scarlet.core.*

/**
 * `STARTS_WITH` and `ENDS_WITH` of two UTF-8 strings.
 *
 * `PREFIX` and `SUFFIX` are aliases. The match is case-sensitive. An empty pattern is true. A
 * wildcard character is literal. A null side is null. A non-string argument names the kind.
 */
private[sql] object SqlStarts:

  def mentioned(function: Function): Boolean =
    val name = function.getName
    name != null && (starts(name) || ends(name))

  def bind(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    if function.isDistinct || function.isUnique || !mentioned(function) then
      SqlConvert.unsupported(function)
    val name = function.getName
    SqlConvert.arguments(function) match
      case List(source, pattern) if isNull(source) || isNull(pattern) => nullBool(frame)
      case List(source, pattern) =>
        val (placed, ordinal) = SqlString.sideText(source, frame)
        val (affixed, at) = SqlString.sideText(pattern, placed)
        (SqlConvert.kindAt(placed, ordinal), SqlConvert.kindAt(affixed, at)) match
          case (ColumnKind.Utf8, ColumnKind.Utf8) =>
            if starts(name) then affixed.bind(ColumnExpr.StartsWith(ordinal, at))
            else affixed.bind(ColumnExpr.EndsWith(ordinal, at))
          case (other, ColumnKind.Utf8) =>
            throw new IllegalArgumentException(s"$name of $other is not supported")
          case (_, other) =>
            throw new IllegalArgumentException(s"$name of $other is not supported")
      case _ => SqlConvert.unsupported(function)

  private def nullBool(frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    val (flagFrame, flag) = frame.bind(ColumnExpr.Lit(ColumnLiteral.Bool(true)))
    val (falseFrame, falsy) = flagFrame.bind(ColumnExpr.Lit(ColumnLiteral.Bool(false)))
    falseFrame.bind(ColumnExpr.Case(flag, None, Some(falsy)))

  private def isNull(expr: Expression): Boolean =
    SqlConvert.unwrap(expr) match
      case _: NullValue => true
      case _ => false

  private def starts(name: String): Boolean =
    named(name, "starts_with") || named(name, "prefix")

  private def ends(name: String): Boolean =
    named(name, "ends_with") || named(name, "suffix")

  private def named(name: String, expected: String): Boolean =
    name != null && name.equalsIgnoreCase(expected)
