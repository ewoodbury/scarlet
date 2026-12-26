package com.ewoodbury.scarlet.core.internal

import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

/**
 * Constant and predicate simplifications on one [[Expr]].
 *
 * A literal-only subtree folds through [[LiteralFold]], so overflow, nulls, and divide-by-zero
 * stay whatever that fold already does. `TRUE AND p` and `FALSE OR p` become `p`, and `FALSE AND
 * p` and `TRUE OR p` become the deciding literal, only when `p` cannot raise. `NULL AND FALSE` is
 * false and `NULL OR TRUE` is true for the same reason: a null literal is not a value, and a quiet
 * null-producing expression is dropped only on that deciding side. `NOT` of a compare flips the
 * operator, except a float or double compare: NaN fails every comparison. A float `<>` is
 * rewritten to `NOT (a < b OR a > b)`, because a fused `<>` is true for NaN. Every other float
 * `NOT` stays. `NOT NOT p` is `p`. A cast whose kind, precision, and scale already match its input
 * is removed. A one-element membership compare becomes the scalar compare.
 */
private[scarlet] object ExprFold:

  def apply(expr: Expr, fields: Vector[ColumnField]): Expr =
    apply(expr, fields, new ExprKindMemo)

  private def apply(expr: Expr, fields: Vector[ColumnField], memo: ExprKindMemo): Expr =
    expr match
      case Expr.Call(op, args) if args.nonEmpty =>
        val done = args.map(apply(_, fields, memo))
        rewritten(op, done, fields, memo).getOrElse(constants(op, done))
      case other => other

  /** One-element `IN` list as the scalar it names. A longer list stays a list. */
  def tighten(compare: ColumnCompare): ColumnCompare =
    if compare.op != CompareOp.Eq then compare
    else
      scalar(compare.literal) match
        case Some(one) => compare.copy(literal = one)
        case None => compare

  /**
   * Column compares equivalent to keeping rows where `expr` matches `compare`.
   *
   * `compare` is a bool test of `expr`. Empty means the caller did not ask. A compare that can
   * raise stays out, so a later join push cannot evaluate it on rows the join would have dropped.
   */
  def columnFilters(
      expr: Expr,
      compare: ColumnCompare,
      fields: Vector[ColumnField],
  ): Option[Vector[(Int, ColumnCompare)]] =
    polarity(compare) match
      case Some(positive) => filters(expr, positive, fields, new ExprKindMemo).filter(_.nonEmpty)
      case None => None

  private def rewritten(
      op: ColumnExpr,
      args: Vector[Expr],
      fields: Vector[ColumnField],
      memo: ExprKindMemo,
  ): Option[Expr] = op match
    case ColumnExpr.And(left, right) =>
      absorb(at(args, left), at(args, right), fields, and = true, memo)
    case ColumnExpr.Or(left, right) =>
      absorb(at(args, left), at(args, right), fields, and = false, memo)
    case ColumnExpr.Not(input) =>
      at(args, input).flatMap(flippedNot(_, fields, memo))
    case ColumnExpr.Cast(input, to) =>
      at(args, input).flatMap(identityCast(_, to, fields, memo))
    case _ => None

  private def constants(op: ColumnExpr, args: Vector[Expr]): Expr =
    val values = args.map(Expr.literal)
    if values.forall(_.isDefined) then
      LiteralFold.expr(op, values).map(Expr.lit).getOrElse(Expr.Call(op, args))
    else Expr.Call(op, args)

  /** `FALSE`/`TRUE` absorption. The kept side must not be able to raise. */
  private def absorb(
      left: Option[Expr],
      right: Option[Expr],
      fields: Vector[ColumnField],
      and: Boolean,
      memo: ExprKindMemo,
  ): Option[Expr] =
    (left, right) match
      case (Some(lhs), Some(rhs)) =>
        val decide = if and then false else true
        (constBool(lhs), constBool(rhs)) match
          case (Some(flag), _) if flag == decide && quiet(rhs, fields, memo) =>
            Some(Expr.lit(ColumnLiteral.Bool(decide)))
          case (_, Some(flag)) if flag == decide && quiet(lhs, fields, memo) =>
            Some(Expr.lit(ColumnLiteral.Bool(decide)))
          case (Some(flag), _) if flag != decide && quiet(rhs, fields, memo) => Some(rhs)
          case (_, Some(flag)) if flag != decide && quiet(lhs, fields, memo) => Some(lhs)
          case _ => None
      case _ => None

  private def flippedNot(
      expr: Expr,
      fields: Vector[ColumnField],
      memo: ExprKindMemo,
  ): Option[Expr] =
    expr match
      case Expr.Call(ColumnExpr.Not(input), args) =>
        at(args, input)
      case Expr.Call(ColumnExpr.Compare(CompareOp.Ne, left, right), args)
          if floatOperands(args, left, right, fields, memo) =>
        Some(orderedInequality(args, left, right))
      case Expr.Call(ColumnExpr.Compare(op, left, right), args)
          if !floatOperands(args, left, right, fields, memo) =>
        Some(Expr.Call(ColumnExpr.Compare(CompareOp.negate(op), left, right), args))
      case _ => None

  /**
   * `NOT (a <> b)` when either side is float or double. `<` and `>` are false for NaN, so `NOT` of
   * their disjunction is true. A fused `<>` would be true for NaN and the row would drop.
   */
  private def orderedInequality(args: Vector[Expr], left: Int, right: Int): Expr =
    val below = Expr.Call(ColumnExpr.Compare(CompareOp.Lt, left, right), args)
    val above = Expr.Call(ColumnExpr.Compare(CompareOp.Gt, left, right), args)
    val either = Expr.Call(ColumnExpr.Or(0, 1), Vector(below, above))
    Expr.Call(ColumnExpr.Not(0), Vector(either))

  /** True when either side is float or double. NaN makes a flipped compare a different answer. */
  private def floatOperands(
      args: Vector[Expr],
      left: Int,
      right: Int,
      fields: Vector[ColumnField],
      memo: ExprKindMemo,
  ): Boolean =
    at(args, left).exists(floating(_, fields, memo)) ||
      at(args, right).exists(floating(_, fields, memo))

  private def floating(expr: Expr, fields: Vector[ColumnField], memo: ExprKindMemo): Boolean =
    Expr.kind(expr, fields, memo).exists(Expr.floating)

  /** A cast that does not change kind, precision, or scale. */
  private def identityCast(
      expr: Expr,
      to: ColumnKind,
      fields: Vector[ColumnField],
      memo: ExprKindMemo,
  ): Option[Expr] =
    Expr.kind(expr, fields, memo).filter(_ == to).map(_ => expr)

  private def filters(
      expr: Expr,
      positive: Boolean,
      fields: Vector[ColumnField],
      memo: ExprKindMemo,
  ): Option[Vector[(Int, ColumnCompare)]] = expr match
    case Expr.Call(ColumnExpr.And(left, right), args) if positive =>
      for
        lhs <- at(args, left).flatMap(filters(_, true, fields, memo))
        rhs <- at(args, right).flatMap(filters(_, true, fields, memo))
      yield lhs ++ rhs
    case Expr.Call(ColumnExpr.Or(left, right), args) if !positive =>
      for
        lhs <- at(args, left).flatMap(filters(_, false, fields, memo))
        rhs <- at(args, right).flatMap(filters(_, false, fields, memo))
      yield lhs ++ rhs
    case Expr.Call(ColumnExpr.Not(input), args) =>
      at(args, input).flatMap(filters(_, !positive, fields, memo))
    case Expr.Call(ColumnExpr.Compare(op, left, right), args) =>
      compareFilter(args, op, left, right, positive, fields, memo)
    case _ => None

  private def compareFilter(
      args: Vector[Expr],
      op: CompareOp,
      left: Int,
      right: Int,
      positive: Boolean,
      fields: Vector[ColumnField],
      memo: ExprKindMemo,
  ): Option[Vector[(Int, ColumnCompare)]] =
    val expr = Expr.Call(ColumnExpr.Compare(op, left, right), args)
    if !quiet(expr, fields, memo) then None
    else
      (at(args, left), at(args, right)) match
        case (Some(Expr.Col(column)), Some(literal)) =>
          directed(column, literal, op, positive, swapped = false, fields, memo)
        case (Some(literal), Some(Expr.Col(column))) =>
          directed(column, literal, op, positive, swapped = true, fields, memo)
        case _ => None

  private def directed(
      column: Int,
      literal: Expr,
      op: CompareOp,
      positive: Boolean,
      swapped: Boolean,
      fields: Vector[ColumnField],
      memo: ExprKindMemo,
  ): Option[Vector[(Int, ColumnCompare)]] =
    val floatColumn =
      fields
        .lift(column)
        .exists(field => Expr.floating(field.kind))
    if swapped && (op == CompareOp.Like || op == CompareOp.Unlike) then None
    else if !positive && (floatColumn || floating(literal, fields, memo)) then None
    else
      Expr.literal(literal).flatMap { value =>
        val directedOp = if swapped then CompareOp.reflect(op) else op
        val finalOp = if positive then directedOp else CompareOp.negate(directedOp)
        val compare = ColumnCompare(finalOp, value)
        fields.lift(column).filter(field => compare.allows(field.kind)).map { _ =>
          Vector(column -> compare)
        }
      }

  private def polarity(compare: ColumnCompare): Option[Boolean] = compare match
    case ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)) => Some(true)
    case ColumnCompare(CompareOp.Ne, ColumnLiteral.Bool(false)) => Some(true)
    case ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(false)) => Some(false)
    case ColumnCompare(CompareOp.Ne, ColumnLiteral.Bool(true)) => Some(false)
    case _ => None

  private def quiet(expr: Expr, fields: Vector[ColumnField], memo: ExprKindMemo): Boolean =
    expr match
      case Expr.Call(ColumnExpr.Case(condition, thenArm, elseArm), args) =>
        at(args, condition).exists(quiet(_, fields, memo)) &&
        thenArm.forall(index => at(args, index).exists(quiet(_, fields, memo))) &&
        elseArm.forall(index => at(args, index).exists(quiet(_, fields, memo)))
      case other => Pushable.safe(other, fields, None, memo)

  private def constBool(expr: Expr): Option[Boolean] =
    Expr.literal(expr).collect { case ColumnLiteral.Bool(value) => value }

  private def at(args: Vector[Expr], index: Int): Option[Expr] = args.lift(index)

  private def scalar(literal: ColumnLiteral): Option[ColumnLiteral] = literal match
    case ColumnLiteral.Int32s(values) => one(values).map(ColumnLiteral.Int32(_))
    case ColumnLiteral.Int64s(values) => one(values).map(ColumnLiteral.Int64(_))
    case ColumnLiteral.Float64s(values) => one(values).map(ColumnLiteral.Float64(_))
    case ColumnLiteral.Float32s(values) => one(values).map(ColumnLiteral.Float32(_))
    case ColumnLiteral.Bools(values) => one(values).map(ColumnLiteral.Bool(_))
    case ColumnLiteral.Utf8s(values) => one(values).map(ColumnLiteral.Utf8(_))
    case ColumnLiteral.Dates(values) => one(values).map(ColumnLiteral.Date(_))
    case ColumnLiteral.Timestamps(values) => one(values).map(ColumnLiteral.Timestamp(_))
    case ColumnLiteral.Times(values) => one(values).map(ColumnLiteral.Time(_))
    case ColumnLiteral.Binaries(values) => one(values).map(ColumnLiteral.Binary(_))
    case ColumnLiteral.Decimals(precision, scale, values) =>
      one(values).map(ColumnLiteral.Decimal(precision, scale, _))
    case ColumnLiteral.Uuids(msbs, lsbs) if msbs.length == 1 && lsbs.length == 1 =>
      for
        msb <- msbs.lift(0)
        lsb <- lsbs.lift(0)
      yield ColumnLiteral.Uuid(msb, lsb)
    case _ => None

  private def one[A](values: Vector[A]): Option[A] =
    values.lift(0).filter(_ => values.length == 1)
