package com.ewoodbury.scarlet.sql

import net.sf.jsqlparser.expression.operators.arithmetic.Concat as Pipe
import net.sf.jsqlparser.expression.{Expression, Function, NullValue, StringValue, TrimFunction}

import com.ewoodbury.scarlet.core.*

/**
 * `UPPER`, `LOWER`, `TRIM`, `LTRIM`, `RTRIM`, `CONCAT`, `||`, and `REVERSE` of a UTF-8 column.
 *
 * Case maps one Unicode code point at a time through [[TextRule]]. Default `TRIM`, `LTRIM`, and
 * `RTRIM` drop Unicode space separators. A second argument, or `TRIM(BOTH 'x' FROM s)`, lists the
 * code points to drop. A null input or a null character list is null. `concat` skips a null
 * argument and is empty if every argument is null. `||` is null if either side is null. A
 * non-string argument names the kind. `reverse` is by Unicode grapheme cluster, matching DuckDB.
 * `isNull` and `named` are also used by the other SQL function binders.
 */
private[sql] object SqlString:

  def mentioned(function: Function): Boolean =
    val name = function.getName
    name != null && (
      named(name, "upper") || named(name, "lower") || named(name, "ltrim") ||
        named(name, "rtrim") || named(name, "trim") || named(name, "concat") ||
        named(name, "reverse")
    )

  def bind(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    if function.isDistinct || function.isUnique then SqlConvert.unsupported(function)
    val name = function.getName
    if named(name, "upper") then unary(function, frame, ColumnExpr.Upper.apply, "upper")
    else if named(name, "lower") then unary(function, frame, ColumnExpr.Lower.apply, "lower")
    else if named(name, "ltrim") then cut(function, frame, TextTrim.Leading)
    else if named(name, "rtrim") then cut(function, frame, TextTrim.Trailing)
    else if named(name, "trim") then cut(function, frame, TextTrim.Both)
    else if named(name, "concat") then bindConcat(function, frame)
    else if named(name, "reverse") then bindReverse(function, frame)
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

  private def bindReverse(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    SqlConvert.arguments(function) match
      case List(source) if isNull(source) => nullText(frame)
      case _ => unary(function, frame, ColumnExpr.Reverse.apply, "reverse")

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

  def bindPipe(pipe: Pipe, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    if isNull(pipe.getLeftExpression) || isNull(pipe.getRightExpression) then nullText(frame)
    else
      val (leftFrame, left) = sideText(pipe.getLeftExpression, frame)
      val (rightFrame, right) = sideText(pipe.getRightExpression, leftFrame)
      (SqlConvert.kindAt(leftFrame, left), SqlConvert.kindAt(rightFrame, right)) match
        case (ColumnKind.Utf8, ColumnKind.Utf8) =>
          rightFrame.bind(ColumnExpr.Concat(left, right, skipNull = false))
        case (ColumnKind.Utf8, other) =>
          throw new IllegalArgumentException(s"|| of $other is not supported")
        case (other, _) =>
          throw new IllegalArgumentException(s"|| of $other is not supported")

  private def bindConcat(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    val parts = SqlConvert.arguments(function)
    if parts.isEmpty then SqlConvert.unsupported(function)
    val present = parts.filterNot(isNull)
    val (emptyFrame, empty) = frame.bind(ColumnExpr.Lit(ColumnLiteral.Utf8("")))
    if present.isEmpty then (emptyFrame, empty)
    else
      present.foldLeft((emptyFrame, empty)) { case ((acc, left), expr) =>
        val (next, right) = sideText(expr, acc)
        (SqlConvert.kindAt(acc, left), SqlConvert.kindAt(next, right)) match
          case (ColumnKind.Utf8, ColumnKind.Utf8) =>
            next.bind(ColumnExpr.Concat(left, right, skipNull = true))
          case (ColumnKind.Utf8, other) =>
            throw new IllegalArgumentException(s"concat of $other is not supported")
          case (other, _) =>
            throw new IllegalArgumentException(s"concat of $other is not supported")
      }

  private[sql] def nullText(frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    val (emptyFrame, empty) = frame.bind(ColumnExpr.Lit(ColumnLiteral.Utf8("")))
    val (flagFrame, flag) = emptyFrame.bind(ColumnExpr.Lit(ColumnLiteral.Bool(true)))
    flagFrame.bind(ColumnExpr.Case(flag, None, Some(empty)))

  private[sql] def isNull(expr: Expression): Boolean =
    SqlConvert.unwrap(expr) match
      case _: NullValue => true
      case _ => false

  private def sourceOf(trim: TrimFunction): Expression =

    if trim.isUsingFromKeyword then trim.getFromExpression else trim.getExpression

  private def charsOf(trim: TrimFunction): Option[Expression] =
    val expr = if trim.isUsingFromKeyword then trim.getExpression else trim.getFromExpression
    Option(expr)

  private def endOf(trim: TrimFunction): TextTrim = Option(trim.getTrimSpecification) match
    case None => TextTrim.Both
    case Some(TrimFunction.TrimSpecification.LEADING) => TextTrim.Leading
    case Some(TrimFunction.TrimSpecification.TRAILING) => TextTrim.Trailing
    case Some(TrimFunction.TrimSpecification.BOTH) => TextTrim.Both

  /** A quoted string in a case, trim, or substring call is a UTF-8 literal, not a date. */
  private[sql] def sideText(expr: Expression, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    SqlConvert.unwrap(expr) match
      case value: StringValue =>
        frame.bind(ColumnExpr.Lit(ColumnLiteral.Utf8(value.getValue)))
      case other => SqlExpr.side(other, frame)

  private[sql] def named(name: String, expected: String): Boolean =
    name != null && name.equalsIgnoreCase(expected)
