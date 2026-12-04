package com.ewoodbury.scarlet.sql

import scala.jdk.CollectionConverters.*

import net.sf.jsqlparser.expression.operators.relational.NamedExpressionList
import net.sf.jsqlparser.expression.{Expression, Function, NullValue}

import com.ewoodbury.scarlet.core.*

/**
 * `POSITION`, `STRPOS`, and `INSTR` of two UTF-8 strings.
 *
 * The result is the 1-based UTF-16 start of the needle, or 0 if it is missing. An empty needle is
 *   1. `POSITION` takes the needle first, only in the `IN` form. `STRPOS` and `INSTR` take the
 *      haystack first. A null side is null. A non-string argument names the kind. The comma form
 *      of `POSITION` is refused, matching DuckDB.
 */
private[sql] object SqlPosition:

  def mentioned(function: Function): Boolean =
    val name = function.getName
    name != null && (named(name, "position") || search(name))

  def bind(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    if function.isDistinct || function.isUnique || !mentioned(function) then
      SqlConvert.unsupported(function)
    val name = function.getName
    if named(name, "position") then bindPosition(function, frame)
    else bindSearch(function, frame)

  private def bindPosition(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    val namedArgs = function.getNamedParameters
    if namedArgs == null then SqlConvert.unsupported(function)
    val names = namedArgs.getNames
    val args = expressionsOf(namedArgs)
    if names == null || names.size != 2 || args.sizeCompare(2) != 0 then
      SqlConvert.unsupported(function)
    val inName = names.get(1)
    if inName == null || !inName.equalsIgnoreCase("in") then SqlConvert.unsupported(function)
    place(function, args(1), args(0), frame)

  private def bindSearch(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    if function.getNamedParameters != null then SqlConvert.unsupported(function)
    SqlConvert.arguments(function) match
      case List(source, needle) => place(function, source, needle, frame)
      case _ => SqlConvert.unsupported(function)

  private def place(
      function: Function,
      source: Expression,
      needle: Expression,
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, Int) =
    if isNull(source) || isNull(needle) then nullInt(frame)
    else
      val name = function.getName
      val (placed, ordinal) = SqlString.sideText(source, frame)
      val (sought, at) = SqlString.sideText(needle, placed)
      (SqlConvert.kindAt(placed, ordinal), SqlConvert.kindAt(sought, at)) match
        case (ColumnKind.Utf8, ColumnKind.Utf8) =>
          sought.bind(ColumnExpr.Position(ordinal, at))
        case (other, ColumnKind.Utf8) =>
          throw new IllegalArgumentException(s"$name of $other is not supported")
        case (_, other) =>
          throw new IllegalArgumentException(s"$name of $other is not supported")

  private def nullInt(frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    val (flagFrame, flag) = frame.bind(ColumnExpr.Lit(ColumnLiteral.Bool(true)))
    val (zeroFrame, zero) = flagFrame.bind(ColumnExpr.Lit(ColumnLiteral.Int32(0)))
    zeroFrame.bind(ColumnExpr.Case(flag, None, Some(zero)))

  private def expressionsOf(named: NamedExpressionList[?]): List[Expression] =
    val raw = named.getExpressions
    if raw == null then Nil
    else raw.asScala.toList.collect { case expression: Expression => expression }

  private def isNull(expr: Expression): Boolean =
    SqlConvert.unwrap(expr) match
      case _: NullValue => true
      case _ => false

  private def search(name: String): Boolean =
    named(name, "strpos") || named(name, "instr")

  private def named(name: String, expected: String): Boolean =
    name != null && name.equalsIgnoreCase(expected)
