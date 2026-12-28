package com.ewoodbury.scarlet.sql.internal

import net.sf.jsqlparser.expression.{Expression, Function, StringValue}

import com.ewoodbury.scarlet.core.ColumnKind
import com.ewoodbury.scarlet.core.internal.{ColumnExpr, ColumnLiteral, CompareOp}

/**
 * `COALESCE` of two or more arguments and `NULLIF` of two arguments, lowered onto
 * [[ColumnExpr.IsNull]] and the existing one-WHEN [[ColumnExpr.Case]].
 *
 * `COALESCE` is `CASE WHEN a IS NOT NULL THEN a ELSE COALESCE(rest)`. A SQL `NULL` argument is
 * skipped. The arms are one kind; an int beside a decimal takes that scale, as in a searched case.
 * `NULLIF(a, b)` is `CASE WHEN a IS NOT NULL AND b IS NOT NULL AND a = b THEN NULL ELSE a`, so a
 * null compare does not make the case condition unknown. `NULLIF(a, NULL)` is `a`.
 */
private[sql] object SqlCoalesce:

  def mentioned(function: Function): Boolean =
    val name = function.getName
    SqlString.named(name, "coalesce") || SqlString.named(name, "nullif") ||
    SqlString.named(name, "ifnull")

  def bind(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    SqlConvert.scalarFunction(function)
    val name = function.getName
    if SqlString.named(name, "coalesce") then coalesce(function, frame)
    else if SqlString.named(name, "nullif") then nullIf(function, frame)
    else if SqlString.named(name, "ifnull") then ifNull(function, frame)
    else SqlConvert.unsupported(function)

  private def coalesce(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    val raw = SqlConvert.arguments(function).map(SqlConvert.unwrap)
    val args = raw.filterNot(nullArg)
    if raw.size < 2 || args.isEmpty then SqlConvert.unsupported(function)
    else coalesceOf(args, frame, function)

  private def coalesceOf(
      args: List[Expression],
      frame: SqlConvert.Frame,
      node: Function,
  ): (SqlConvert.Frame, Int) =
    args match
      case List(only) => coalesceArg(only, frame)
      case head :: rest =>
        val (leftFrame, leftOrd) = coalesceArg(head, frame)
        val (flagged, isNullAt) = leftFrame.bind(ColumnExpr.IsNull(leftOrd))
        val (presentFrame, presentAt) = flagged.bind(ColumnExpr.Not(isNullAt))
        val (rightFrame, rightOrd) = coalesceOf(rest, presentFrame, node)
        val (aligned, thenAt, elseAt) = SqlCase.align(rightFrame, Some(leftOrd), Some(rightOrd))
        if !SqlCase.sameKind(aligned, thenAt, aligned, elseAt) then SqlConvert.unsupported(node)
        aligned.bind(ColumnExpr.Case(presentAt, thenAt, elseAt))
      case Nil => SqlConvert.unsupported(node)

  /** `IFNULL(a, b)` is `COALESCE(a, b)`. */
  private def ifNull(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    if SqlConvert.arguments(function).size != 2 then SqlConvert.unsupported(function)
    else coalesce(function, frame)

  private def nullIf(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    SqlConvert.arguments(function).map(SqlConvert.unwrap) match
      case List(left, right) if nullArg(left) && nullArg(right) =>
        SqlConvert.unsupported(function)
      case List(left, right) if nullArg(left) =>
        val (rightFrame, rightOrd) = bindArg(right, frame)
        constantCase(rightFrame, thenAt = None, elseAt = Some(rightOrd))
      case List(left, right) if nullArg(right) =>
        val (leftFrame, leftOrd) = bindArg(left, frame)
        constantCase(leftFrame, thenAt = Some(leftOrd), elseAt = Some(leftOrd))
      case List(left, right) =>
        equalNullIf(left, right, frame, function)
      case _ => SqlConvert.unsupported(function)

  /** A case guarded by a constant true flag. */
  private def constantCase(
      frame: SqlConvert.Frame,
      thenAt: Option[Int],
      elseAt: Option[Int],
  ): (SqlConvert.Frame, Int) =
    val (truth, flag) = frame.bind(ColumnExpr.Lit(ColumnLiteral.Bool(true)))
    truth.bind(ColumnExpr.Case(flag, thenAt, elseAt))

  private def equalNullIf(
      left: Expression,
      right: Expression,
      frame: SqlConvert.Frame,
      node: Function,
  ): (SqlConvert.Frame, Int) =
    val (leftFrame, leftOrd) = bindArg(left, frame)
    val (rightFrame, rightOrd) = bindArg(right, leftFrame)
    val (aligned, leftAt, rightAt) = SqlCase.align(rightFrame, Some(leftOrd), Some(rightOrd))
    val leftCol = leftAt.getOrElse(SqlConvert.unsupported(node))
    val rightCol = rightAt.getOrElse(SqlConvert.unsupported(node))
    if !comparable(aligned, leftAt, rightAt) then SqlConvert.unsupported(node)
    val (eqFrame, eqAt) = aligned.bind(ColumnExpr.Compare(CompareOp.Eq, leftCol, rightCol))
    val (leftNullFrame, leftNull) = eqFrame.bind(ColumnExpr.IsNull(leftCol))
    val (leftPresentFrame, leftPresent) = leftNullFrame.bind(ColumnExpr.Not(leftNull))
    val (rightNullFrame, rightNull) = leftPresentFrame.bind(ColumnExpr.IsNull(rightCol))
    val (rightPresentFrame, rightPresent) = rightNullFrame.bind(ColumnExpr.Not(rightNull))
    val (bothFrame, both) = rightPresentFrame.bind(ColumnExpr.And(leftPresent, rightPresent))
    val (condFrame, cond) = bothFrame.bind(ColumnExpr.And(both, eqAt))
    condFrame.bind(ColumnExpr.Case(cond, None, Some(leftCol)))

  /** A string literal binds as text. Every other argument uses [[SqlExpr.side]]. */
  private def bindArg(expr: Expression, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    SqlConvert.unwrap(expr) match
      case value: StringValue => SqlCase.bindText(value, frame)
      case other => SqlExpr.side(other, frame)

  /** As [[bindArg]], but a string literal stays text even when it looks like a date or time. */
  private def coalesceArg(expr: Expression, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    SqlConvert.unwrap(expr) match
      case value: StringValue => bindTextLiteral(value, frame)
      case other => SqlExpr.side(other, frame)

  /** A string literal as text only, even when it looks like a date or time. */
  private def bindTextLiteral(
      value: StringValue,
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, Int) =
    val text = value.getValue
    if text == null then SqlConvert.unsupported(value)
    frame.bind(ColumnExpr.Lit(ColumnLiteral.Utf8(text)))

  /** Same kind, or two decimals whose precision or scale may differ. */
  private def comparable(
      frame: SqlConvert.Frame,
      left: Option[Int],
      right: Option[Int],
  ): Boolean =
    SqlCase.sameKind(frame, left, frame, right) || decimalPair(frame, left, right)

  private def decimalPair(
      frame: SqlConvert.Frame,
      left: Option[Int],
      right: Option[Int],
  ): Boolean =
    (left, right) match
      case (Some(leftAt), Some(rightAt)) =>
        (SqlConvert.kindAt(frame, leftAt), SqlConvert.kindAt(frame, rightAt)) match
          case (ColumnKind.Decimal(_, _), ColumnKind.Decimal(_, _)) => true
          case _ => false
      case _ => false

  private def nullArg(expr: Expression): Boolean = SqlParams.isNull(expr)
