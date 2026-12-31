package com.ewoodbury.scarlet.sql.internal

import net.sf.jsqlparser.expression.*

import com.ewoodbury.scarlet.core.internal.{ColumnExpr, ScarletFailure}

/**
 * `regexp_matches(s, pattern)` with a literal pattern: true when the pattern matches anywhere in
 * `s`, as DuckDB returns. The pattern is baked into the compute and compiled once per batch in
 * `WideText.regexpMatches`, never per row. A non-literal pattern, or a third argument, stays
 * refused. A null input stays null.
 *
 * `regexp_replace` and `regexp_extract` are claimed here only to refuse them by name: no
 * `ColumnExpr` node computes a regex replace or extract, and adding one would mean a new kernel,
 * so every form — literal pattern, non-literal pattern, or a flag argument — stays refused. The
 * one bound form, `regexp_replace` with the exact host pattern and replacement, is claimed earlier
 * by `SqlExpr.replaceHost` and never reaches this binder.
 */
private[sql] object SqlRegexp:

  /** Only `regexp_matches` is a boolean expression; the other names are claimed to refuse. */
  def matches(function: Function): Boolean =
    SqlString.named(function.getName, "regexp_matches")

  def mentioned(function: Function): Boolean =
    val name = function.getName
    name != null &&
    (name.equalsIgnoreCase("regexp_matches") || name.equalsIgnoreCase("regexp_replace") ||
      name.equalsIgnoreCase("regexp_extract"))

  def bind(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    SqlConvert.scalarFunction(function)
    if !mentioned(function) then SqlConvert.unsupported(function)
    if function.getNamedParameters != null then SqlConvert.unsupported(function)
    if !SqlString.named(function.getName, "regexp_matches") then
      throw ScarletFailure.unsupported(
        s"${function.getName.toLowerCase(java.util.Locale.ROOT)} is not supported",
      )
    SqlConvert.arguments(function) match
      case List(source, pattern) =>
        val literal = SqlConvert.unwrap(pattern) match
          case value: StringValue => value.getValue
          case other => SqlConvert.unsupported(other)
        val (placed, ordinal) = SqlString.sideText(source, frame)
        SqlString.requireUtf8(placed, ordinal, function.getName)
        placed.bind(ColumnExpr.RegexpMatches(ordinal, literal))
      case _ => SqlConvert.unsupported(function)
