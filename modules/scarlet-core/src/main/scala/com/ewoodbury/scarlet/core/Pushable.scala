package com.ewoodbury.scarlet.core

/**
 * The computes [[Optimize]] may move below a join, where they see rows the join would drop. Only
 * computes that cannot throw qualify: int, long, float, and double add, subtract, and multiply,
 * which wrap or round; a divide by a present nonzero literal; compares other than `LIKE` and of no
 * decimal; `AND`, `OR`, `NOT`; `IS NULL`; `IS TRUE`; and literals. Decimal arithmetic can
 * overflow, so it stays.
 */
private[core] object Pushable:

  /**
   * The same compute over other ordinals, or `None` when an operand does not map or it is not
   * listed.
   */
  def remap(expr: ColumnExpr, at: Int => Option[Int]): Option[ColumnExpr] = expr match
    case ColumnExpr.Add(l, r) => two(at, l, r)(ColumnExpr.Add(_, _))
    case ColumnExpr.Sub(l, r) => two(at, l, r)(ColumnExpr.Sub(_, _))
    case ColumnExpr.Mul(l, r) => two(at, l, r)(ColumnExpr.Mul(_, _))
    case ColumnExpr.Div(l, r) => two(at, l, r)(ColumnExpr.Div(_, _))
    case ColumnExpr.Compare(op, l, r) => two(at, l, r)(ColumnExpr.Compare(op, _, _))
    case ColumnExpr.And(l, r) => two(at, l, r)(ColumnExpr.And(_, _))
    case ColumnExpr.Or(l, r) => two(at, l, r)(ColumnExpr.Or(_, _))
    case ColumnExpr.Not(i) => at(i).map(ColumnExpr.Not(_))
    case ColumnExpr.IsNull(i) => at(i).map(ColumnExpr.IsNull(_))
    case ColumnExpr.IsTrue(i) => at(i).map(ColumnExpr.IsTrue(_))
    case lit: ColumnExpr.Lit => Some(lit)
    case _ => None

  private def two(at: Int => Option[Int], l: Int, r: Int)(
      make: (Int, Int) => ColumnExpr,
  ): Option[ColumnExpr] = at(l).flatMap(left => at(r).map(right => make(left, right)))

  /** True when `expr` over `input` cannot throw. */
  def safe(
      expr: ColumnExpr,
      input: Rel,
      literals: Option[Vector[Option[ColumnLiteral]]],
  ): Boolean =
    WideFields.knownRel(input) match
      case None => false
      case Some(fields) =>
        def plain(o: Int) = fields.lift(o).exists(f => plainKinds.contains(f.kind))
        def decimal(o: Int) = fields.lift(o).forall(_.kind.isInstanceOf[ColumnKind.Decimal])
        expr match
          case ColumnExpr.Add(l, r) => plain(l) && plain(r)
          case ColumnExpr.Sub(l, r) => plain(l) && plain(r)
          case ColumnExpr.Mul(l, r) => plain(l) && plain(r)
          case ColumnExpr.Div(l, r) =>
            plain(l) && plain(r) && literals.flatMap(_.lift(r)).flatten.exists(nonzero)
          // A decimal compare rescales, which can overflow.
          case ColumnExpr.Compare(op, l, r) =>
            op != CompareOp.Like && op != CompareOp.Unlike &&
            ColumnExpr.resultKind(expr, fields).isDefined && !decimal(l) && !decimal(r)
          case _ => ColumnExpr.resultKind(expr, fields).isDefined

  /**
   * True when `input` has no column named `name`; the stage refuses a compute that repeats one.
   */
  def freeName(input: Rel, name: String): Boolean =
    WideFields.knownRel(input).exists(fields => !fields.exists(_.name == name))

  private val plainKinds: Set[ColumnKind] =
    Set(ColumnKind.Int32, ColumnKind.Int64, ColumnKind.Float32, ColumnKind.Float64)

  private def nonzero(literal: ColumnLiteral): Boolean = literal match
    case ColumnLiteral.Int32(v) => v != 0
    case ColumnLiteral.Int64(v) => v != 0L
    case _ => false
