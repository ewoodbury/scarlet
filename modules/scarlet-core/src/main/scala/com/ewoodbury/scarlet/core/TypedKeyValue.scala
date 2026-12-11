package com.ewoodbury.scarlet.core

/**
 * A typed `keys` or `values` stored as [[Rel.Project]].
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

  private def pick[A](source: Plan[?], pick: ColumnPick): Plan[A] =
    Plan.RelOp(
      Rel.Project(Rel.ElemScan(), Vector.empty, Some(pick)),
      Vector(source),
    )
