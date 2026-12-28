package com.ewoodbury.scarlet.sql.internal

import net.sf.jsqlparser.expression.*

import com.ewoodbury.scarlet.core.internal.ColumnExpr

/**
 * `regexp_matches(s, pattern)` with a literal pattern: true when the pattern matches anywhere in
 * `s`, as DuckDB returns. The pattern is baked into the compute and compiled once per batch in
 * `WideText.regexpMatches`, never per row. A non-literal pattern, or a third argument, stays
 * refused. A null input stays null.
 */
private[sql] object SqlRegexp:

  def mentioned(function: Function): Boolean =
    SqlString.named(function.getName, "regexp_matches")

  def bind(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    SqlConvert.scalarFunction(function)
    if !mentioned(function) then SqlConvert.unsupported(function)
    if function.getNamedParameters != null then SqlConvert.unsupported(function)
    SqlConvert.arguments(function) match
      case List(source, pattern) =>
        val literal = SqlConvert.unwrap(pattern) match
          case value: StringValue => value.getValue
          case other => SqlConvert.unsupported(other)
        val (placed, ordinal) = SqlString.sideText(source, frame)
        SqlString.requireUtf8(placed, ordinal, function.getName)
        placed.bind(ColumnExpr.RegexpMatches(ordinal, literal))
      case _ => SqlConvert.unsupported(function)
