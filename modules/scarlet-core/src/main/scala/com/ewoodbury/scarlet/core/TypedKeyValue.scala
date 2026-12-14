package com.ewoodbury.scarlet.core

/**
 * A typed `keys`, `values`, `mapValues`, `mapIntKey`, `filterKeys`, or `filterValues` stored as
 * [[Rel]]. The picks are [[Rel.Project]]; the slot filters are [[Rel.FilterOpaque]].
 *
 * The child plan is the rel source. The rel input is a placeholder, the same way a typed sort
 * stores [[Rel.ElemScan]]. Wide SQL projects leave the pick unset. The row stage and the columnar
 * planner match this rel. There is no second plan node.
 */
private[scarlet] object TypedKeyValue:

  def keys[K, V](source: Plan[(K, V)]): Plan[K] =
    pick(source, ColumnPick.Key)

  def values[K, V](source: Plan[(K, V)]): Plan[V] =
    pick(source, ColumnPick.Value)

  /**
   * A `mapValues`: an opaque value project. The non-empty spec holds the closure, which tells it
   * apart from `values`, whose spec is empty. The stored [[ColumnKind]] is a placeholder nothing
   * reads: lowering asks [[FunctionWitness]] on the closure, as it did on the old plan node.
   */
  def mapValues[K, V, B](source: Plan[(K, V)], f: V => B): Plan[(K, B)] =
    Plan.RelOp(
      Rel.Project(
        Rel.ElemScan(),
        Vector(Expr.Opaque(f, Vector(Expr.Col(0)), ColumnKind.Int32, "apply") -> "value"),
        Some(ColumnPick.Value),
      ),
      Vector(source),
    )

  /**
   * A `mapIntKey`: an opaque key project. The non-empty spec holds the closure, which tells it
   * apart from `keys`, whose spec is empty. The stored [[ColumnKind]] is a placeholder nothing
   * reads: the function is the `Int => Int` witness, as it was on the old plan node.
   */
  def mapIntKey(source: Plan[(Int, Int)], f: Int => Int): Plan[(Int, Int)] =
    Plan.RelOp(
      Rel.Project(
        Rel.ElemScan(),
        Vector(Expr.Opaque(f, Vector(Expr.Col(0)), ColumnKind.Int32, "apply") -> "key"),
        Some(ColumnPick.Key),
      ),
      Vector(source),
    )

  /** A `filterKeys` or `filterValues`: one slot filter over the pair source, the pick named. */
  def filterSlot[K, V](source: Plan[(K, V)], pick: ColumnPick, p: AnyRef): Plan[(K, V)] =
    Plan.RelOp(
      Rel.FilterOpaque(Rel.ElemScan(), p, Some(pick)),
      Vector(source),
    )

  private def pick[A](source: Plan[?], pick: ColumnPick): Plan[A] =
    Plan.RelOp(
      Rel.Project(Rel.ElemScan(), Vector.empty, Some(pick)),
      Vector(source),
    )
