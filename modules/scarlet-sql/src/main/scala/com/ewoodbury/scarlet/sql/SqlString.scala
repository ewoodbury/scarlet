package com.ewoodbury.scarlet.sql

import net.sf.jsqlparser.expression.{Expression, Function, StringValue, TrimFunction}

import com.ewoodbury.scarlet.core.*

/**
 * `UPPER`, `LOWER`, `TRIM`, `LTRIM`, and `RTRIM` of a UTF-8 column.
 *
 * Case maps one Unicode code point at a time through [[TextRule]]. Default `TRIM`, `LTRIM`, and
 * `RTRIM` drop Unicode space separators. A second argument, or `TRIM(BOTH 'x' FROM s)`, lists the
 * code points to drop. A null input or a null character list is null. A non-string argument names
 * the kind.
 */
private[sql] object SqlString:

  def mentioned(function: Function): Boolean =
    val name = function.getName
    name != null && (
      named(name, "upper") || named(name, "lower") || named(name, "ltrim") ||
        named(name, "rtrim") || named(name, "trim")
    )

  def bind(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    if function.isDistinct || function.isUnique then SqlConvert.unsupported(function)
    val name = function.getName
    if named(name, "upper") then unary(function, frame, ColumnExpr.Upper.apply, "upper")
    else if named(name, "lower") then unary(function, frame, ColumnExpr.Lower.apply, "lower")
    else if named(name, "ltrim") then cut(function, frame, TextTrim.Leading)
    else if named(name, "rtrim") then cut(function, frame, TextTrim.Trailing)
    else if named(name, "trim") then cut(function, frame, TextTrim.Both)
    else SqlConvert.unsupported(function)

  def bindTrim(trim: TrimFunction, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    val source = sourceOf(trim)
    if source == null then SqlConvert.unsupported(trim)
    val (placed, ordinal) = sideText(source, frame)
    charsOf(trim) match
      case None => bindCut(placed, ordinal, endOf(trim), None, "trim")
      case Some(chars) =>
        val (listed, at) = sideText(chars, placed)
        bindCut(listed, ordinal, endOf(trim), Some(at), "trim")

  def inputs(trim: TrimFunction): List[Expression] =
    Option(sourceOf(trim)).toList ++ charsOf(trim).toList

  private def unary(
      function: Function,
      frame: SqlConvert.Frame,
      expr: Int => ColumnExpr,
      name: String,
  ): (SqlConvert.Frame, Int) =
    val args = SqlConvert.arguments(function)
    if args.size != 1 then SqlConvert.unsupported(function)
    val source = args.lift(0).getOrElse(SqlConvert.unsupported(function))
    val (placed, ordinal) = sideText(source, frame)
    SqlConvert.kindAt(placed, ordinal) match
      case ColumnKind.Utf8 => placed.bind(expr(ordinal))
      case other => throw new IllegalArgumentException(s"$name of $other is not supported")

  private def cut(
      function: Function,
      frame: SqlConvert.Frame,
      end: TextTrim,
  ): (SqlConvert.Frame, Int) =
    SqlConvert.arguments(function) match
      case List(source) =>
        val (placed, ordinal) = sideText(source, frame)
        bindCut(placed, ordinal, end, None, "trim")
      case List(source, chars) =>
        val (placed, ordinal) = sideText(source, frame)
        val (listed, at) = sideText(chars, placed)
        bindCut(listed, ordinal, end, Some(at), "trim")
      case _ => SqlConvert.unsupported(function)

  private def bindCut(
      frame: SqlConvert.Frame,
      ordinal: Int,
      end: TextTrim,
      chars: Option[Int],
      name: String,
  ): (SqlConvert.Frame, Int) =
    (SqlConvert.kindAt(frame, ordinal), chars.map(at => SqlConvert.kindAt(frame, at))) match
      case (ColumnKind.Utf8, None) =>
        frame.bind(ColumnExpr.Trim(ordinal, end, None))
      case (ColumnKind.Utf8, Some(ColumnKind.Utf8)) =>
        frame.bind(ColumnExpr.Trim(ordinal, end, chars))
      case (ColumnKind.Utf8, Some(other)) =>
        throw new IllegalArgumentException(s"$name of $other is not supported")
      case (other, _) =>
        throw new IllegalArgumentException(s"$name of $other is not supported")

  private def sourceOf(trim: TrimFunction): Expression =
    if trim.isUsingFromKeyword then trim.getFromExpression else trim.getExpression

  private def charsOf(trim: TrimFunction): Option[Expression] =
    val expr = if trim.isUsingFromKeyword then trim.getExpression else trim.getFromExpression
    Option(expr)

  private def endOf(trim: TrimFunction): TextTrim = trim.getTrimSpecification match
    case null => TextTrim.Both
    case TrimFunction.TrimSpecification.LEADING => TextTrim.Leading
    case TrimFunction.TrimSpecification.TRAILING => TextTrim.Trailing
    case TrimFunction.TrimSpecification.BOTH => TextTrim.Both

  /** A quoted string in a case or trim call is a UTF-8 literal, not a date. */
  private def sideText(expr: Expression, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    SqlConvert.unwrap(expr) match
      case value: StringValue =>
        frame.bind(ColumnExpr.Lit(ColumnLiteral.Utf8(value.getValue)))
      case other => SqlExpr.side(other, frame)

  private def named(name: String, expected: String): Boolean =
    name != null && name.equalsIgnoreCase(expected)
