package com.ewoodbury.scarlet.core.internal

import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

/**
 * The computes [[Optimize]] may move below a join, where they see rows the join would drop. Only
 * trees that cannot throw qualify: int, long, float, and double add, subtract, and multiply, which
 * wrap or round; a divide by a present nonzero int literal; compares other than `LIKE` and of no
 * decimal, whose rescale can overflow; `AND`, `OR`, `NOT`; `IS NULL`; `IS TRUE`; and literals.
 * Decimal arithmetic can overflow, so it stays.
 */
private[core] object Pushable:

  /** True when `expr` over `fields`, whose literal columns are `literals`, cannot throw. */
  def safe(
      expr: Expr,
      fields: Vector[ColumnField],
      literals: Option[Vector[Option[ColumnLiteral]]],
  ): Boolean = safe(expr, fields, literals, new ExprKindMemo)

  def safe(
      expr: Expr,
      fields: Vector[ColumnField],
      literals: Option[Vector[Option[ColumnLiteral]]],
      memo: ExprKindMemo,
  ): Boolean = expr match
    case Expr.Col(_) => true
    case _: Expr.Opaque => false
    case Expr.Call(op, args) =>
      val kinds = args.map(Expr.kind(_, fields, memo))
      def plain(o: Int) = kinds.lift(o).flatten.exists(plainKinds.contains)
      def decimal(o: Int) = kinds.lift(o).flatten.forall(_.isInstanceOf[ColumnKind.Decimal])
      def nonzero(o: Int) = args
        .lift(o)
        .flatMap {
          case Expr.Col(c) => literals.flatMap(_.lift(c)).flatten
          case other => Expr.literal(other)
        }
        .exists {
          case ColumnLiteral.Int32(v) => v != 0
          case ColumnLiteral.Int64(v) => v != 0L
          case _ => false
        }
      val argFields = kinds.zipWithIndex.flatMap((k, i) => k.map(ColumnField(s"a$i", _)))
      val node = op match
        case ColumnExpr.Add(l, r) => plain(l) && plain(r)
        case ColumnExpr.Sub(l, r) => plain(l) && plain(r)
        case ColumnExpr.Mul(l, r) => plain(l) && plain(r)
        case ColumnExpr.Div(l, r) => plain(l) && plain(r) && nonzero(r)
        case ColumnExpr.Compare(cmp, l, r) =>
          cmp != CompareOp.Like && cmp != CompareOp.Unlike && !decimal(l) && !decimal(r) &&
          ColumnExpr.resultKind(op, argFields).isDefined
        case _: ColumnExpr.Lit | _: ColumnExpr.And | _: ColumnExpr.Or | _: ColumnExpr.Not |
            _: ColumnExpr.IsNull | _: ColumnExpr.IsTrue =>
          argFields.size == args.size && ColumnExpr.resultKind(op, argFields).isDefined
        case _ => false
      node && args.forall(safe(_, fields, literals, memo))

  private val plainKinds: Set[ColumnKind] =
    Set(ColumnKind.Int32, ColumnKind.Int64, ColumnKind.Float32, ColumnKind.Float64)
