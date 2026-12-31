package com.ewoodbury.scarlet.sql.internal

import scala.jdk.CollectionConverters.*

import net.sf.jsqlparser.expression.operators.arithmetic.Concat as Pipe
import net.sf.jsqlparser.expression.operators.relational.NamedExpressionList
import net.sf.jsqlparser.expression.{Expression, Function, NullValue, StringValue, TrimFunction}

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{ColumnExpr, ColumnLiteral, ScarletFailure, TextTrim}

/**
 * `UPPER`, `LOWER`, `TRIM`, `LTRIM`, `RTRIM`, `CONCAT`, `||`, `REVERSE`, and `MD5` of a UTF-8
 * column, plus the `LEN`/`CHARACTER_LENGTH` aliases of `length` and the `UCASE`/`LCASE` aliases of
 * `UPPER`/`LOWER`.
 *
 * Case maps one Unicode code point at a time through [[TextRule]]. Default `TRIM`, `LTRIM`, and
 * `RTRIM` drop Unicode space separators. A second argument, or `TRIM(BOTH 'x' FROM s)`, lists the
 * code points to drop. A null input or a null character list is null. `concat` skips a null
 * argument and is empty if every argument is null. `||` is null if either side is null. An int,
 * long, decimal, or bool argument to `concat` or `||` is cast to text, as a varchar cast does; a
 * float, date, timestamp, or time operand is refused. A non-string argument to the other functions
 * names the kind. `reverse` is by Unicode grapheme cluster, matching DuckDB. `isNull` and `named`
 * are also used by the other SQL function binders.
 */
private[sql] object SqlString:

  def mentioned(function: Function): Boolean =
    val name = function.getName
    named(name, "upper") || named(name, "lower") || named(name, "ucase") ||
    named(name, "lcase") || named(name, "ltrim") || named(name, "rtrim") ||
    named(name, "trim") || named(name, "concat") || named(name, "reverse") ||
    named(name, "md5") ||
    named(name, "len") || named(name, "character_length")

  def bind(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    SqlConvert.scalarFunction(function)
    val name = function.getName
    if named(name, "upper") then unary(function, frame, ColumnExpr.Upper.apply, "upper")
    else if named(name, "lower") then unary(function, frame, ColumnExpr.Lower.apply, "lower")
    else if named(name, "ucase") then caseAlias(function, frame, ColumnExpr.Upper.apply, "ucase")
    else if named(name, "lcase") then caseAlias(function, frame, ColumnExpr.Lower.apply, "lcase")
    else if named(name, "len") then lengthOf(function, frame, "len")
    else if named(name, "character_length") then lengthOf(function, frame, "character_length")
    else if named(name, "ltrim") then cut(function, frame, TextTrim.Leading)
    else if named(name, "rtrim") then cut(function, frame, TextTrim.Trailing)
    else if named(name, "trim") then cut(function, frame, TextTrim.Both)
    else if named(name, "concat") then bindConcat(function, frame)
    else if named(name, "reverse") then bindReverse(function, frame)
    else if named(name, "md5") then bindMd5(function, frame)
    else SqlConvert.unsupported(function)

  def bindTrim(trim: TrimFunction, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    val source = sourceOf(trim)
    if source == null then SqlConvert.unsupported(trim)
    else if isNull(source) then nullText(frame)
    else
      val (placed, ordinal) = sideText(source, frame)
      charsOf(trim) match
        case None => bindCut(placed, ordinal, endOf(trim), None, "trim")
        case Some(chars) if isNull(chars) => nullText(frame)
        case Some(chars) =>
          val (listed, at) = sideText(chars, placed)
          bindCut(listed, ordinal, endOf(trim), Some(at), "trim")

  def inputs(trim: TrimFunction): List[Expression] =
    Option(sourceOf(trim)).toList ++ charsOf(trim).toList

  private def bindReverse(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    SqlConvert.arguments(function) match
      case List(source) if isNull(source) => nullText(frame)
      case _ => unary(function, frame, ColumnExpr.Reverse.apply, "reverse")

  private def bindMd5(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    SqlConvert.arguments(function) match
      case List(source) if isNull(source) => nullText(frame)
      case _ => unary(function, frame, ColumnExpr.Md5.apply, "md5")

  /** `UCASE`/`LCASE` as `UPPER`/`LOWER`, with a null literal staying null. */
  private def caseAlias(
      function: Function,
      frame: SqlConvert.Frame,
      expr: Int => ColumnExpr,
      name: String,
  ): (SqlConvert.Frame, Int) =
    SqlConvert.arguments(function) match
      case List(source) if isNull(source) => nullText(frame)
      case _ => unary(function, frame, expr, name)

  /** `LEN`/`CHARACTER_LENGTH` as `length`: the same `Len` node, a null literal staying null. */
  private def lengthOf(
      function: Function,
      frame: SqlConvert.Frame,
      name: String,
  ): (SqlConvert.Frame, Int) =
    SqlConvert.arguments(function) match
      case List(only) if isNull(only) => SqlParams.nullColumn(ColumnKind.Int32, frame)
      case List(only) =>
        val (placed, ordinal) = sideText(only, frame)
        SqlNested.listLength(placed, ordinal).getOrElse {
          requireUtf8(placed, ordinal, name)
          placed.bind(ColumnExpr.Len(ordinal))
        }
      case _ => SqlConvert.unsupported(function)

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
    requireUtf8(placed, ordinal, name)
    placed.bind(expr(ordinal))

  private def cut(
      function: Function,
      frame: SqlConvert.Frame,
      end: TextTrim,
  ): (SqlConvert.Frame, Int) =
    SqlConvert.arguments(function) match
      case List(source) if isNull(source) => nullText(frame)
      case List(source) =>
        val (placed, ordinal) = sideText(source, frame)
        bindCut(placed, ordinal, end, None, "trim")
      case List(source, _) if isNull(source) => nullText(frame)
      case List(_, chars) if isNull(chars) => nullText(frame)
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
        throw ScarletFailure.unsupported(s"$name of $other is not supported")
      case (other, _) =>
        throw ScarletFailure.unsupported(s"$name of $other is not supported")

  def bindPipe(pipe: Pipe, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    if isNull(pipe.getLeftExpression) || isNull(pipe.getRightExpression) then nullText(frame)
    else
      val (leftFrame, left) = asText(pipe.getLeftExpression, frame, "||")
      val (rightFrame, right) = asText(pipe.getRightExpression, leftFrame, "||")
      rightFrame.bind(ColumnExpr.Concat(left, right, skipNull = false))

  private def bindConcat(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    val parts = SqlConvert.arguments(function)
    if parts.isEmpty then SqlConvert.unsupported(function)
    val present = parts.filterNot(isNull)
    val (emptyFrame, empty) = frame.bind(ColumnExpr.Lit(ColumnLiteral.Utf8("")))
    if present.isEmpty then (emptyFrame, empty)
    else
      present.foldLeft((emptyFrame, empty)) { case ((acc, left), expr) =>
        val (next, right) = asText(expr, acc, "concat")
        next.bind(ColumnExpr.Concat(left, right, skipNull = true))
      }

  /**
   * An operand for `concat` or `||`: text stays text, an int, long, decimal, or bool is cast to
   * text as a varchar cast does, and anything else is refused naming the kind. A cast keeps a null
   * value null, so `||` still returns null when either side is null.
   */
  private def asText(
      expr: Expression,
      frame: SqlConvert.Frame,
      name: String,
  ): (SqlConvert.Frame, Int) =
    val (placed, ordinal) = sideText(expr, frame)
    SqlConvert.kindAt(placed, ordinal) match
      case ColumnKind.Utf8 => (placed, ordinal)
      case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Decimal(_, _) | ColumnKind.Bool =>
        placed.bind(ColumnExpr.Cast(ordinal, ColumnKind.Utf8))
      case other => throw ScarletFailure.unsupported(s"$name of $other is not supported")

  /** The expressions of a named argument list, dropping any non-expression entry. */
  private[sql] def namedExpressions(
      named: NamedExpressionList[?],
  ): List[Expression] =
    named.asScala.toList.collect { case expression: Expression => expression }

  /** Refuse unless the bound cell is UTF-8, naming the function and the found kind. */
  private[sql] def requireUtf8(frame: SqlConvert.Frame, ordinal: Int, name: String): Unit =
    SqlConvert.kindAt(frame, ordinal) match
      case ColumnKind.Utf8 => ()
      case other => throw ScarletFailure.unsupported(s"$name of $other is not supported")

  private[sql] def nullText(frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    SqlParams.nullColumn(ColumnKind.Utf8, frame)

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
