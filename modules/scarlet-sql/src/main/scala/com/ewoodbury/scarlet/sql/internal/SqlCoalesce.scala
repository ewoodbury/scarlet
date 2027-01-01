package com.ewoodbury.scarlet.sql.internal

import net.sf.jsqlparser.expression.{Expression, Function, StringValue}

import com.ewoodbury.scarlet.core.ColumnKind
import com.ewoodbury.scarlet.core.internal.{
  ColumnExpr,
  ColumnLiteral,
  CompareOp,
  DecimalRules,
  ScarletFailure,
}

/**
 * `COALESCE` of two or more arguments and `NULLIF` of two arguments, lowered onto
 * [[ColumnExpr.IsNull]] and the existing one-WHEN [[ColumnExpr.Case]].
 *
 * `COALESCE` is `CASE WHEN a IS NOT NULL THEN a ELSE COALESCE(rest)`. A SQL `NULL` argument is
 * skipped. The arms are one kind; an int beside a decimal takes that scale, as in a searched case.
 * An int beside a long becomes a long, a long beside a decimal becomes a decimal at the maximum
 * precision, and a decimal beside a double becomes a double, as DuckDB widens them. An int or a
 * long beside a double becomes a double. `NULLIF(a, b)` is
 * `CASE WHEN a IS NOT NULL AND b IS NOT NULL AND a = b THEN NULL ELSE a`, so a null compare does
 * not make the case condition unknown. `NULLIF(a, NULL)` is `a`.
 */
private[sql] object SqlCoalesce:

  def mentioned(function: Function): Boolean =
    val name = function.getName
    SqlString.named(name, "coalesce") || SqlString.named(name, "nullif") ||
    SqlString.named(name, "ifnull")

  def bind(function: Function, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    SqlConvert.scalarFunction(function)
    if SqlConvert.arguments(function).exists(SqlUserCall.contains) then
      throw ScarletFailure.unsupported(
        s"${function.getName.toLowerCase(java.util.Locale.ROOT)} with a user function is not supported",
      )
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
        // Only the rows whose first argument is null compute the others.
        val outer = frame.userMask
        val (maskedFrame, mask) = outer match
          case None => (presentFrame, isNullAt)
          case Some(previous) => presentFrame.bind(ColumnExpr.And(previous, isNullAt))
        val (restFrame, rightOrd) = coalesceOf(rest, maskedFrame.copy(userMask = Some(mask)), node)
        val rightFrame = restFrame.copy(userMask = outer)
        val (aligned0, thenAt, elseAt) = SqlCase.align(rightFrame, Some(leftOrd), Some(rightOrd))
        val (aligned, widenedThen, widenedElse) = widenPair(aligned0, thenAt, elseAt)
        if !SqlCase.sameKind(aligned, widenedThen, aligned, widenedElse) then
          SqlConvert.unsupported(node)
        aligned.bind(ColumnExpr.Case(presentAt, widenedThen, widenedElse))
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
    val (aligned0, leftAt, rightAt) = SqlCase.align(rightFrame, Some(leftOrd), Some(rightOrd))
    val (aligned, widenedLeft, widenedRight) = widenPair(aligned0, leftAt, rightAt)
    val leftCol = widenedLeft.getOrElse(SqlConvert.unsupported(node))
    val rightCol = widenedRight.getOrElse(SqlConvert.unsupported(node))
    if !comparable(aligned, widenedLeft, widenedRight) then SqlConvert.unsupported(node)
    val (eqFrame, eqAt) = aligned.bind(ColumnExpr.Compare(CompareOp.Eq, leftCol, rightCol))
    val (leftNullFrame, leftNull) = eqFrame.bind(ColumnExpr.IsNull(leftCol))
    val (leftPresentFrame, leftPresent) = leftNullFrame.bind(ColumnExpr.Not(leftNull))
    val (rightNullFrame, rightNull) = leftPresentFrame.bind(ColumnExpr.IsNull(rightCol))
    val (rightPresentFrame, rightPresent) = rightNullFrame.bind(ColumnExpr.Not(rightNull))
    val (bothFrame, both) = rightPresentFrame.bind(ColumnExpr.And(leftPresent, rightPresent))
    val (condFrame, cond) = bothFrame.bind(ColumnExpr.And(both, eqAt))
    // Two decimals are compared at one size, and the result keeps the size of the first.
    val kinds = (SqlConvert.kindAt(rightFrame, leftOrd), SqlConvert.kindAt(rightFrame, rightOrd))
    val result = kinds match
      case (_: ColumnKind.Decimal, _: ColumnKind.Decimal) => leftOrd
      case _ => leftCol
    condFrame.bind(ColumnExpr.Case(cond, None, Some(result)))

  /** A string literal binds through `textOf`. Every other argument uses [[SqlExpr.side]]. */
  private def sideOrText(
      expr: Expression,
      frame: SqlConvert.Frame,
      textOf: StringValue => (SqlConvert.Frame, Int),
  ): (SqlConvert.Frame, Int) =
    SqlConvert.unwrap(expr) match
      case value: StringValue => textOf(value)
      case other => SqlExpr.side(other, frame)

  /** A string literal binds as text. Every other argument uses [[SqlExpr.side]]. */
  private def bindArg(expr: Expression, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    sideOrText(expr, frame, value => SqlCase.bindText(value, frame))

  /** As [[bindArg]], but a string literal stays text even when it looks like a date or time. */
  private def coalesceArg(expr: Expression, frame: SqlConvert.Frame): (SqlConvert.Frame, Int) =
    sideOrText(expr, frame, bindTextLiteral(_, frame))

  /** A string literal as text only, even when it looks like a date or time. */
  private def bindTextLiteral(
      value: StringValue,
      frame: SqlConvert.Frame,
  ): (SqlConvert.Frame, Int) =
    val text = value.getValue
    if text == null then SqlConvert.unsupported(value)
    frame.bind(ColumnExpr.Lit(ColumnLiteral.Utf8(text)))

  /**
   * Widen one numeric pair before the same-kind check, using existing `Cast` nodes: an Int32
   * beside an Int64 becomes Int64, an Int64 beside a decimal becomes a decimal at the maximum
   * precision, a decimal beside Float64 becomes Float64, and an Int32 or Int64 beside Float64
   * becomes Float64. Every other pair stays as [[SqlCase.align]] left it.
   */
  private def widenPair(
      frame: SqlConvert.Frame,
      thenArm: Option[Int],
      elseArm: Option[Int],
  ): (SqlConvert.Frame, Option[Int], Option[Int]) =
    (thenArm, elseArm) match
      case (Some(left), Some(right)) =>
        (SqlConvert.kindAt(frame, left), SqlConvert.kindAt(frame, right)) match
          case (ColumnKind.Int32, ColumnKind.Int64) =>
            castArm(frame, left, right, ColumnKind.Int64, castLeft = true)
          case (ColumnKind.Int64, ColumnKind.Int32) =>
            castArm(frame, left, right, ColumnKind.Int64, castLeft = false)
          case (ColumnKind.Int64, ColumnKind.Decimal(precision, scale)) =>
            widenInt64Decimal(
              frame,
              intOrd = left,
              decimalOrd = right,
              precision,
              scale,
              intFirst = true,
            )
          case (ColumnKind.Decimal(precision, scale), ColumnKind.Int64) =>
            widenInt64Decimal(
              frame,
              intOrd = right,
              decimalOrd = left,
              precision,
              scale,
              intFirst = false,
            )
          case (ColumnKind.Decimal(_, _), ColumnKind.Float64) =>
            castArm(frame, left, right, ColumnKind.Float64, castLeft = true)
          case (ColumnKind.Float64, ColumnKind.Decimal(_, _)) =>
            castArm(frame, left, right, ColumnKind.Float64, castLeft = false)
          case (ColumnKind.Int32, ColumnKind.Float64) =>
            castArm(frame, left, right, ColumnKind.Float64, castLeft = true)
          case (ColumnKind.Float64, ColumnKind.Int32) =>
            castArm(frame, left, right, ColumnKind.Float64, castLeft = false)
          case (ColumnKind.Int64, ColumnKind.Float64) =>
            castArm(frame, left, right, ColumnKind.Float64, castLeft = true)
          case (ColumnKind.Float64, ColumnKind.Int64) =>
            castArm(frame, left, right, ColumnKind.Float64, castLeft = false)
          case (one: ColumnKind.Decimal, other: ColumnKind.Decimal) if one != other =>
            val target = SqlDecimal.both(one, other)
            val (first, resized) = SqlDecimal.resize(frame, left, one, target)
            val (second, also) = SqlDecimal.resize(first, right, other, target)
            (second, Some(resized), Some(also))
          case _ => (frame, thenArm, elseArm)
      case _ => (frame, thenArm, elseArm)

  /** Cast one side of a pair to `target`, keeping the other arm as it was. */
  private def castArm(
      frame: SqlConvert.Frame,
      left: Int,
      right: Int,
      target: ColumnKind,
      castLeft: Boolean,
  ): (SqlConvert.Frame, Option[Int], Option[Int]) =
    if castLeft then
      val (next, cast) = frame.bind(ColumnExpr.Cast(left, target))
      (next, Some(cast), Some(right))
    else
      val (next, cast) = frame.bind(ColumnExpr.Cast(right, target))
      (next, Some(left), Some(cast))

  /** An Int64 becomes the maximum-precision decimal at the decimal arm's scale. */
  private def widenInt64Decimal(
      frame: SqlConvert.Frame,
      intOrd: Int,
      decimalOrd: Int,
      precision: Int,
      scale: Int,
      intFirst: Boolean,
  ): (SqlConvert.Frame, Option[Int], Option[Int]) =
    val target = ColumnKind.Decimal(DecimalRules.MaxPrecision, scale)
    val (casted, cast) = frame.bind(ColumnExpr.Cast(intOrd, target))
    val gap = DecimalRules.MaxPrecision - precision
    val (done, widened) =
      if gap > 0 then
        val (withOne, one) = casted.bind(ColumnExpr.Lit(ColumnLiteral.Decimal(gap, 0, 1L)))
        val (next, product) = withOne.bind(ColumnExpr.Mul(decimalOrd, one))
        (next, product)
      else (casted, decimalOrd)
    if intFirst then (done, Some(cast), Some(widened)) else (done, Some(widened), Some(cast))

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
