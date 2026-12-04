package com.ewoodbury.scarlet.sql

import net.sf.jsqlparser.expression.{Expression, Function, NullValue}

import com.ewoodbury.scarlet.core.*

/**
 * `SPLIT_PART` of a UTF-8 string, a UTF-8 delimiter, and an int32 or int64 index.
 *
 * The index is 1-based. Zero or an out-of-range index is empty, and a negative index counts from
 * the end. An empty delimiter splits by Unicode code point. A null side is null. A two-argument
 * call, a non-string text or delimiter, or a decimal index names the kind or is unsupported.
 */
private[sql] object SqlSplitPart:

  def mentioned(function: Function): Boolean =
    val name = function.getName
    name != null && named(name, "split_part")

  def bind(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    if function.isDistinct || function.isUnique || !mentioned(function) then
      SqlConvert.unsupported(function)
    SqlConvert.arguments(function) match
      case List(source, delim, index) if isNull(source) || isNull(delim) || isNull(index) =>
        SqlString.nullText(frame)
      case List(source, delim, index) =>
        val (placed, ordinal) = SqlString.sideText(source, frame)
        val (separated, at) = SqlString.sideText(delim, placed)
        val (counted, pos) = SqlExpr.side(index, separated)
        (
          SqlConvert.kindAt(placed, ordinal),
          SqlConvert.kindAt(separated, at),
          SqlConvert.kindAt(counted, pos),
        ) match
          case (ColumnKind.Utf8, ColumnKind.Utf8, ColumnKind.Int32 | ColumnKind.Int64) =>
            counted.bind(ColumnExpr.SplitPart(ordinal, at, pos))
          case (ColumnKind.Utf8, ColumnKind.Utf8, other) =>
            throw new IllegalArgumentException(s"split_part count of $other is not supported")
          case (ColumnKind.Utf8, other, _) =>
            throw new IllegalArgumentException(s"split_part of $other is not supported")
          case (other, _, _) =>
            throw new IllegalArgumentException(s"split_part of $other is not supported")
      case _ => SqlConvert.unsupported(function)

  private def isNull(expr: Expression): Boolean =
    SqlConvert.unwrap(expr) match
      case _: NullValue => true
      case _ => false

  private def named(name: String, expected: String): Boolean =
    name != null && name.equalsIgnoreCase(expected)
