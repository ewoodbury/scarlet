package com.ewoodbury.scarlet.sql.internal

import net.sf.jsqlparser.expression.{Expression, Function}

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.ColumnExpr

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
    SqlString.named(name, "position") || search(name)

  def bind(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    SqlConvert.scalarFunction(function)
    if !mentioned(function) then SqlConvert.unsupported(function)
    val name = function.getName
    if SqlString.named(name, "position") then bindPosition(function, frame)
    else bindSearch(function, frame)

  private def bindPosition(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    val namedArgs = function.getNamedParameters
    if namedArgs == null then SqlConvert.unsupported(function)
    val names = namedArgs.getNames
    val (needle, source) = SqlString.namedExpressions(namedArgs) match
      case List(first, second) if names != null && names.size == 2 => (first, second)
      case _ => SqlConvert.unsupported(function)
    val inName = names.get(1)
    if inName == null || !inName.equalsIgnoreCase("in") then SqlConvert.unsupported(function)
    place(function, source, needle, frame)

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
    if SqlString.isNull(source) || SqlString.isNull(needle) then
      SqlParams.nullColumn(ColumnKind.Int32, frame)
    else
      val name = function.getName
      val (placed, ordinal) = SqlString.sideText(source, frame)
      val (sought, at) = SqlString.sideText(needle, placed)
      SqlString.requireUtf8(placed, ordinal, name)
      SqlString.requireUtf8(sought, at, name)
      sought.bind(ColumnExpr.Position(ordinal, at))

  private def search(name: String): Boolean =
    SqlString.named(name, "strpos") || SqlString.named(name, "instr")
