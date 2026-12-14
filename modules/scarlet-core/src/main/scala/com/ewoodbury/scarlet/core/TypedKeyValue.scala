package com.ewoodbury.scarlet.core

/**
 * A typed `keys`, `values`, `filterKeys`, or `filterValues` stored as [[Rel]].
 * * The picks are [[Rel.Project]]; the slot filters are [[Rel.FilterOpaque]].
 *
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
