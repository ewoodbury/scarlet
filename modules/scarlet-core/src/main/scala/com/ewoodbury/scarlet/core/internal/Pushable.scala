package com.ewoodbury.scarlet.core.internal

import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

/**
 * The computes [[Optimize]] may move below a join, where they see rows the join would drop. Only
 * trees that cannot throw qualify: float and double add, subtract, multiply, and divide by a
 * present nonzero literal, which round or give infinity; int and long division by a literal other
 * than 0 and -1, which cannot overflow; int and long add, subtract, and multiply can overflow, so
 * they stay. Compares other than `LIKE` and of no decimal, whose rescale can overflow; `AND`,
 * `OR`, `NOT`; `IS NULL`; `IS TRUE`; and literals. Decimal arithmetic can overflow, so it stays.
 */
private[core] object Pushable:

  /** True when `expr` over `fields`, whose literal columns are `literals`, cannot throw. */
  def safe(
      expr: Expr,
      fields: Vector[ColumnField],
      literals: Option[Vector[Option[ColumnLiteral]]],
  ): Boolean = expr match
    case Expr.Col(_) => true
    case _: Expr.Opaque => false
    case Expr.Call(op, args) =>
      val kinds = args.map(Expr.kind(_, fields))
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

      /** A literal divisor other than 0 or -1, which no integer dividend can overflow against. */
      def safeDivisor(o: Int) = args
        .lift(o)
        .flatMap {
          case Expr.Col(c) => literals.flatMap(_.lift(c)).flatten
          case other => Expr.literal(other)
        }
        .exists {
          case ColumnLiteral.Int32(v) => v != 0 && v != -1
          case ColumnLiteral.Int64(v) => v != 0L && v != -1L
          case _ => false
        }
      val argFields = kinds.zipWithIndex.flatMap((k, i) => k.map(ColumnField(s"a$i", _)))
      def floating(o: Int) = kinds.lift(o).flatten.exists(floatingKinds.contains)
      def integral(o: Int) = kinds.lift(o).flatten.exists(integralKinds.contains)
      val node = op match
        case ColumnExpr.Add(l, r) => floating(l) && floating(r)
        case ColumnExpr.Sub(l, r) => floating(l) && floating(r)
        case ColumnExpr.Mul(l, r) => floating(l) && floating(r)
        case ColumnExpr.Div(l, r) =>
          (floating(l) && floating(r) && nonzero(r)) ||
          (integral(l) && integral(r) && safeDivisor(r))
        case ColumnExpr.Compare(cmp, l, r) =>
          cmp != CompareOp.Like && cmp != CompareOp.Unlike && !decimal(l) && !decimal(r) &&
          ColumnExpr.resultKind(op, argFields).isDefined
        case _: ColumnExpr.Lit | _: ColumnExpr.And | _: ColumnExpr.Or | _: ColumnExpr.Not |
            _: ColumnExpr.IsNull | _: ColumnExpr.IsTrue | _: ColumnExpr.Field |
            _: ColumnExpr.Element | _: ColumnExpr.Lookup | _: ColumnExpr.Size |
            _: ColumnExpr.HasElement | _: ColumnExpr.Slice =>
          argFields.size == args.size && ColumnExpr.resultKind(op, argFields).isDefined
        case _: ColumnExpr.UserCall => false
        case _ => false
      node && args.forall(safe(_, fields, literals))

  private val floatingKinds: Set[ColumnKind] =
    Set(ColumnKind.Float32, ColumnKind.Float64)

  private val integralKinds: Set[ColumnKind] =
    Set(ColumnKind.Int32, ColumnKind.Int64)
