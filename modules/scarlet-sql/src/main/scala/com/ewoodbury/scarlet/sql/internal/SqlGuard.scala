package com.ewoodbury.scarlet.sql.internal

import net.sf.jsqlparser.expression.*
import net.sf.jsqlparser.expression.operators.arithmetic.*
import net.sf.jsqlparser.expression.operators.relational.*

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{ColumnExpr, DecimalRules}

/**
 * Keeps a branch of a CASE from failing for a row that does not take it.
 *
 * Every branch is computed for the whole batch. One input of an expression that can fail is null
 * where the branch is not taken, and a null input never fails. An expression that cannot fail is
 * left alone, so its speed does not change. The second side of an AND or an OR is such a branch
 * too: `n <> 0 AND x // n > 3` does not fail where `n` is zero.
 */
private[sql] object SqlGuard:

  /** `expr` in a branch that only the rows of `mask` take. */
  def masked(
      frame: SqlConvert.Frame,
      expr: ColumnExpr,
      mask: Int,
  ): (SqlConvert.Frame, ColumnExpr) =
    risky(expr, SqlConvert.kindAt(frame, _)) match
      case None => (frame, expr)
      case Some(input) =>
        // This Case cannot fail, so it is not masked itself.
        val (next, blanked) = frame.bind(ColumnExpr.Case(mask, Some(input), None))
        (next, replaced(expr, blanked))

  /**
   * Binds the second side of an AND or an OR. Where the first side is `skip`, it decides the
   * result alone, and the second side is not computed.
   */
  def second(expr: Expression, frame: SqlConvert.Frame, first: Int, skip: Boolean)(
      bind: (Expression, SqlConvert.Frame) => (SqlConvert.Frame, Int),
  ): (SqlConvert.Frame, Int) =
    if !mayFail(expr) || SqlSubquery.nested(expr) then bind(expr, frame)
    else
      val outer = frame.userMask
      val plain = frame.copy(userMask = None)
      val (asked, decided) = if skip then (plain, first) else plain.bind(ColumnExpr.Not(first))
      val (known, surely) = asked.bind(ColumnExpr.IsTrue(decided))
      val (open, needed) = known.bind(ColumnExpr.Not(surely))
      val (ready, mask) =
        outer.fold((open, needed))(taken => open.bind(ColumnExpr.And(taken, needed)))
      val (done, ordinal) = bind(expr, ready.copy(userMask = Some(mask)))
      (done.copy(userMask = outer), ordinal)

  /** Whether `expr` computes something of a column that might fail for some row. */
  private def mayFail(expr: Expression): Boolean =
    if expr == null then false
    else
      SqlConvert.unwrap(expr) match
        case _: Addition | _: Subtraction | _: Multiplication | _: Division | _: IntegerDivision |
            _: Modulo | _: CastExpression | _: Function | _: CaseExpression =>
          SqlCommaLink.columnsIn(expr).nonEmpty
        case signed: SignedExpression => mayFail(signed.getExpression)
        case not: NotExpression => mayFail(not.getExpression)
        case empty: IsNullExpression => mayFail(empty.getLeftExpression)
        case in: InExpression => mayFail(in.getLeftExpression) || mayFail(in.getRightExpression)
        case between: Between =>
          mayFail(between.getLeftExpression) || mayFail(between.getBetweenExpressionStart) ||
          mayFail(between.getBetweenExpressionEnd)
        case binary: BinaryExpression =>
          mayFail(binary.getLeftExpression) || mayFail(binary.getRightExpression)
        case _ => false

  /** The input to make null, when `expr` can fail for some value of it. */
  private def risky(expr: ColumnExpr, kind: Int => ColumnKind): Option[Int] =
    expr match
      case ColumnExpr.Cast(input, to) if !holds(kind(input), to) => pickable(input, kind)
      case ColumnExpr.Add(left, right) if overflows(kind(left), kind(right), product = false) =>
        pickable(left, kind)
      case ColumnExpr.Sub(left, right) if overflows(kind(left), kind(right), product = false) =>
        pickable(left, kind)
      case ColumnExpr.Mul(left, right) if overflows(kind(left), kind(right), product = true) =>
        pickable(left, kind)
      case ColumnExpr.Div(left, right) if exact(kind(left)) && exact(kind(right)) =>
        pickable(left, kind)
      case ColumnExpr.Rem(left, _) => pickable(left, kind)
      case ColumnExpr.Round(input, digits) if digits < 0 => pickable(input, kind)
      case ColumnExpr.Chr(input) => pickable(input, kind)
      case ColumnExpr.ToTimestamp(input) => pickable(input, kind)
      case ColumnExpr.MakeDate(year, _, _) => pickable(year, kind)
      case _ => None

  private def replaced(expr: ColumnExpr, input: Int): ColumnExpr =
    expr match
      case ColumnExpr.Cast(_, to) => ColumnExpr.Cast(input, to)
      case ColumnExpr.Add(_, right) => ColumnExpr.Add(input, right)
      case ColumnExpr.Sub(_, right) => ColumnExpr.Sub(input, right)
      case ColumnExpr.Mul(_, right) => ColumnExpr.Mul(input, right)
      case ColumnExpr.Div(_, right) => ColumnExpr.Div(input, right)
      case ColumnExpr.Rem(_, right) => ColumnExpr.Rem(input, right)
      case ColumnExpr.Round(_, digits) => ColumnExpr.Round(input, digits)
      case ColumnExpr.Chr(_) => ColumnExpr.Chr(input)
      case ColumnExpr.ToTimestamp(_) => ColumnExpr.ToTimestamp(input)
      case ColumnExpr.MakeDate(_, month, day) => ColumnExpr.MakeDate(input, month, day)
      case other => other

  /** A kind that [[ColumnExpr.Case]] can give. */
  private def pickable(input: Int, kind: Int => ColumnKind): Option[Int] =
    kind(input) match
      case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float32 | ColumnKind.Float64 |
          ColumnKind.Bool | ColumnKind.Utf8 | ColumnKind.Date | ColumnKind.Timestamp |
          ColumnKind.Decimal(_, _) =>
        Some(input)
      case _ => None

  private def exact(kind: ColumnKind): Boolean =
    whole(kind) || (kind match
      case ColumnKind.Decimal(_, _) => true
      case _ => false)

  private def whole(kind: ColumnKind): Boolean =
    kind == ColumnKind.Int32 || kind == ColumnKind.Int64

  /** Two integers can pass their kind. Two decimals cannot, while the result has the digits. */
  private def overflows(left: ColumnKind, right: ColumnKind, product: Boolean): Boolean =
    (left, right) match
      case (ColumnKind.Decimal(one, _), ColumnKind.Decimal(other, _)) =>
        if product then one + other > DecimalRules.MaxPrecision
        else math.max(one, other) >= DecimalRules.MaxPrecision
      case _ => exact(left) && exact(right)

  /** Whether `to` has a value for every value of `from`. */
  private def holds(from: ColumnKind, to: ColumnKind): Boolean =
    (from, to) match
      case (one, other) if one == other => true
      case (ColumnKind.Int32, ColumnKind.Int64) => true
      case (kind, ColumnKind.Float64) => kind != ColumnKind.Utf8
      case (kind, ColumnKind.Float32) => whole(kind)
      case (ColumnKind.Int32, ColumnKind.Decimal(precision, scale)) =>
        precision - scale >= DecimalRules.Int32Precision
      case (ColumnKind.Int64, ColumnKind.Decimal(precision, scale)) => precision - scale >= 19
      case (kind, ColumnKind.Utf8) => kind != ColumnKind.Date && kind != ColumnKind.Timestamp
      case (ColumnKind.Date, ColumnKind.Timestamp) => true
      case _ => false
