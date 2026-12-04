package com.ewoodbury.scarlet.sql

import net.sf.jsqlparser.expression.{Expression, Function, NullValue}

import com.ewoodbury.scarlet.core.*

/**
 * `ASCII` of a UTF-8 string and `CHR` of an int32 code point.
 *
 * ASCII is the first Unicode code point, or 0 if the string is empty. CHR is Int32-only. A code
 * point outside 0..10FFFF or a UTF-16 surrogate is an error naming the code point. A null side is
 * null. A non-string ASCII argument or a non-int CHR argument names the kind.
 */
private[sql] object SqlAscii:

  def mentioned(function: Function): Boolean =
    val name = function.getName
    name != null && (named(name, "ascii") || named(name, "chr"))

  def bind(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    if function.isDistinct || function.isUnique || !mentioned(function) then
      SqlConvert.unsupported(function)
    val name = function.getName
    if named(name, "ascii") then bindAscii(function, frame) else bindChr(function, frame)

  private def bindAscii(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    SqlConvert.arguments(function) match
      case List(source) if isNull(source) => nullInt(frame)
      case List(source) =>
        val (placed, ordinal) = SqlString.sideText(source, frame)
        SqlConvert.kindAt(placed, ordinal) match
          case ColumnKind.Utf8 => placed.bind(ColumnExpr.Ascii(ordinal))
          case other => throw new IllegalArgumentException(s"ascii of $other is not supported")
      case _ => SqlConvert.unsupported(function)

  private def bindChr(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    SqlConvert.arguments(function) match
      case List(source) if isNull(source) => SqlString.nullText(frame)
      case List(source) =>
        val (placed, ordinal) = SqlExpr.side(source, frame)
        SqlConvert.kindAt(placed, ordinal) match
          case ColumnKind.Int32 => placed.bind(ColumnExpr.Chr(ordinal))
          case other => throw new IllegalArgumentException(s"chr of $other is not supported")
      case _ => SqlConvert.unsupported(function)

  private def nullInt(frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    val (flagFrame, flag) = frame.bind(ColumnExpr.Lit(ColumnLiteral.Bool(true)))
    val (zeroFrame, zero) = flagFrame.bind(ColumnExpr.Lit(ColumnLiteral.Int32(0)))
    zeroFrame.bind(ColumnExpr.Case(flag, None, Some(zero)))

  private def isNull(expr: Expression): Boolean =
    SqlConvert.unwrap(expr) match
      case _: NullValue => true
      case _ => false

  private def named(name: String, expected: String): Boolean =
    name != null && name.equalsIgnoreCase(expected)
