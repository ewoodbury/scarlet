package com.ewoodbury.scarlet.core

/**
 * Builds an element chain as a [[Plan.RelOp]] instead of a [[Plan.MapOp]].
 *
 * The chain states its kind at the source, so a plan that carries it reaches the planner with the
 * closure already in a node the element lowering can read. A step over an existing chain joins it,
 * so a stack of typed steps is one [[Rel]] and one physical pipeline, not a nest of one-step ones.
 *
 * Everything the chain cannot state - a pair, a triple, a wide row, a closure whose `apply` is not
 * the specialised one, a map that changes kind - answers `None`, and the caller keeps the node it
 * had. That is the same set the planner would refuse, so the two paths agree.
 */
private[scarlet] object ElemChain:

  /** `base.map(f)` as one element chain, or `None` when the chain cannot name itself. */
  def map[A, B](
      base: Plan[A],
      f: A => B,
  )(using input: ElemKind[A], output: ElemKind[B]): Option[Plan[B]] =
    for
      kind <- input.column
      result <- output.column if result == kind && input.declaresMap(f)
    yield extend[A, B](base)(rel => Rel.Project(rel, Vector(opaque(f, kind) -> "elem")))

  /** `base.filter(p)` as one element chain, or `None` when the chain cannot name itself. */
  def filter[A](
      base: Plan[A],
      p: A => Boolean,
  )(using input: ElemKind[A]): Option[Plan[A]] =
    for
      _ <- input.column if input.declaresPredicate(p)
    yield extend[A, A](base)(rel => Rel.FilterOpaque(rel, p))

  /**
   * `step` over `base`. A chain that already states its kind is extended, so every step lands in
   * one rel; anything else starts a chain over the plan it was given.
   */
  private def extend[A, B](base: Plan[A])(step: Rel => Rel): Plan[B] = base match
    case Plan.RelOp(rel, sources) if isChain(rel) => Plan.RelOp[B](step(rel), sources)
    case _ => Plan.RelOp[B](step(Rel.ElemScan()), Vector(base))

  /** True when every node from `rel` to its source is a step an element chain can carry. */
  private def isChain(rel: Rel): Boolean = rel match
    case Rel.ElemScan(_) => true
    case Rel.Project(input, _) => isChain(input)
    case Rel.FilterOpaque(input, _) => isChain(input)
    case _ => false

  private def opaque(fn: AnyRef, kind: ColumnKind): Expr =
    Expr.Opaque(fn, Vector(Expr.Col(0)), kind, "apply")
