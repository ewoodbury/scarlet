package com.ewoodbury.scarlet.core.internal

import java.util

import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

/**
 * A column expression as a tree over input ordinals. `Call(op, args)` applies `op`, whose operand
 * ordinals index `args`, so `Call(Add(0, 1), Vector(Col(3), Col(5)))` is column 3 plus column 5.
 * Kinds and semantics are those of [[ColumnExpr]].
 *
 * `Opaque(fn, inputs, kind, witness)` is a typed closure over its inputs, yielding `kind`. It is
 * built only from a proven specialized signature (`witness`, e.g. `apply$mcII$sp`), so an executor
 * runs it without boxing. It is a barrier: `Optimize` never merges, duplicates, drops, or moves a
 * row operator across it, so the closure runs once per input row, like the typed row path.
 */
private[scarlet] enum Expr:
  case Col(at: Int)
  case Call(op: ColumnExpr, args: Vector[Expr])
  case Opaque(fn: AnyRef, inputs: Vector[Expr], kind: ColumnKind, witness: String)

private[scarlet] object Expr:

  /** `expr` over input columns as a one-level tree. */
  def of(expr: ColumnExpr): Expr =
    val operands = ColumnExpr.operands(expr)
    Call(ColumnExpr.mapOperands(expr, operands.indexOf), operands.map(Col(_)))

  /** The literal `value`. */
  def lit(value: ColumnLiteral): Expr = Call(ColumnExpr.Lit(value), Vector.empty)

  /** Every column leaf `o` replaced by `at(o)`. */
  def substitute(expr: Expr, at: Int => Expr): Expr = expr match
    case Col(ordinal) => at(ordinal)
    case Call(op, args) => Call(op, args.map(substitute(_, at)))
    case Opaque(fn, inputs, kind, witness) =>
      Opaque(fn, inputs.map(substitute(_, at)), kind, witness)

  /** Every column leaf moved by `at`, or `None` when one does not map. */
  def moved(expr: Expr, at: Int => Option[Int]): Option[Expr] =
    def all(args: Vector[Expr]) = args.foldLeft(Option(Vector.empty[Expr]))((done, arg) =>
      done.flatMap(d => moved(arg, at).map(d :+ _)),
    )
    expr match
      case Col(ordinal) => at(ordinal).map(Col(_))
      case Call(op, args) => all(args).map(Call(op, _))
      case Opaque(fn, inputs, kind, witness) => all(inputs).map(Opaque(fn, _, kind, witness))

  /** Input ordinals the tree reads. */
  def columns(expr: Expr): Set[Int] = expr match
    case Col(ordinal) => Set(ordinal)
    case Call(_, args) => args.flatMap(columns).toSet
    case Opaque(_, inputs, _, _) => inputs.flatMap(columns).toSet

  /** Float32 or Float64. NaN fails every compare, so these kinds stay under `NOT`. */
  def floating(kind: ColumnKind): Boolean =
    kind == ColumnKind.Float32 || kind == ColumnKind.Float64

  /** Kind of `expr` over `fields`, or `None` when some node does not apply. */
  def kind(expr: Expr, fields: Vector[ColumnField]): Option[ColumnKind] =
    kindCached(expr, fields, new util.HashMap[Expr, Option[ColumnKind]]())

  /**
   * [[kind]] sharing one memo across a whole top-level computation. The cache is local to the
   * caller, so `Expr` stays immutable and thread-safe; repeated subtrees resolve in O(1).
   */
  private[scarlet] def kindCached(
      expr: Expr,
      fields: Vector[ColumnField],
      cache: util.HashMap[Expr, Option[ColumnKind]],
  ): Option[ColumnKind] =
    val hit = cache.get(expr)
    if hit != null then hit
    else
      val computed = expr match
        case Col(ordinal) => fields.lift(ordinal).map(_.kind)
        case Call(op, args) if args.forall(_.isInstanceOf[Col]) =>
          leaf(expr).flatMap(ColumnExpr.resultKind(_, fields))
        case Call(op, args) =>
          val kinds = args.map(kindCached(_, fields, cache))
          if kinds.forall(_.isDefined) then
            ColumnExpr.resultKind(op, kinds.flatten.map(ColumnField("a", _)))
          else None
        case Opaque(_, inputs, out, _) =>
          Option.when(inputs.forall(kindCached(_, fields, cache).isDefined))(out)
      cache.put(expr, computed)
      computed

  /** Output fields of `spec` over `input`; a kept column under its own name is the same field. */
  def fields(
      input: Vector[ColumnField],
      spec: Vector[(Expr, String)],
  ): Option[Vector[ColumnField]] =
    val cache = new util.HashMap[Expr, Option[ColumnKind]]()
    spec.foldLeft(Option(Vector.empty[ColumnField])) {
      case (Some(acc), (Col(at), name)) =>
        input.lift(at).map { field =>
          acc :+ (if field.name.equals(name) then field else field.copy(name = name))
        }
      case (Some(acc), (expr, name)) =>
        kindCached(expr, input, cache)
          .filter(_ => name.nonEmpty)
          .map(found => acc :+ ColumnField(name, found))
      case (None, _) => None
    }

  /** A call whose arguments are all columns, as one compute over input ordinals. */
  def leaf(expr: Expr): Option[ColumnExpr] = expr match
    case Call(op, args) if args.forall(_.isInstanceOf[Col]) =>
      Some(
        ColumnExpr.mapOperands(
          op,
          i => args.lift(i) match { case Some(Col(at)) => at; case _ => i },
        ),
      )
    case _ => None

  /** True when some node of `expr` is an [[Expr.Opaque]] closure. */
  def opaque(expr: Expr): Boolean = expr match
    case Col(_) => false
    case Call(_, args) => args.exists(opaque)
    case Opaque(_, _, _, _) => true

  /** The literal of a literal node. */
  def literal(expr: Expr): Option[ColumnLiteral] = expr match
    case Call(ColumnExpr.Lit(value), _) => Some(value)
    case _ => None

  /**
   * Three-address computes that append `exprs` to a row of `width` columns. Equal subtrees are
   * computed once, except that two equal computed expressions each get their own column. Returns
   * the computes and the ordinal of each expression.
   */
  def flatten(exprs: Vector[Expr], width: Int): (Vector[ColumnExpr], Vector[Int]) =
    exprs.foldLeft((Vector.empty[ColumnExpr], Vector.empty[Int], Map.empty[Expr, Int])) {
      case ((computes, ordinals, seen), expr) =>
        val (more, at, known) = place(expr, width, computes, seen)
        more.lift(at - width) match
          case Some(dup) if at >= width && ordinals.contains(at) =>
            (more :+ dup, ordinals :+ (width + more.size), known)
          case _ => (more, ordinals :+ at, known)
    } match
      case (computes, ordinals, _) => (computes, ordinals)

  private def place(
      expr: Expr,
      width: Int,
      computes: Vector[ColumnExpr],
      seen: Map[Expr, Int],
  ): (Vector[ColumnExpr], Int, Map[Expr, Int]) = expr match
    case Col(ordinal) => (computes, ordinal, seen)
    case call @ Call(op, args) =>
      seen.get(call) match
        case Some(at) => (computes, at, seen)
        case None =>
          val (done, ats, known) = args.foldLeft((computes, Vector.empty[Int], seen)) {
            case ((c, a, s), arg) =>
              val (c2, at, s2) = place(arg, width, c, s)
              (c2, a :+ at, s2)
          }
          val at = width + done.size
          (done :+ ColumnExpr.mapOperands(op, ats), at, known + (call -> at))
    case _: Opaque => throw new IllegalArgumentException("an opaque closure has no column compute")
