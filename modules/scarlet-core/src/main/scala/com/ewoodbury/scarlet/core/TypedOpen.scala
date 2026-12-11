package com.ewoodbury.scarlet.core

/**
 * Opens a typed aggregate at the root.
 *
 * A typed sort stays [[Rel.Sort]]. A typed distinct stays [[Rel.Distinct]]. A typed set stays
 * [[Rel.Union]], [[Rel.Intersect]], or [[Rel.Except]].
 *
 * The aggregate rewrites only that root. A matcher that looks at a child opens that child.
 */
private[scarlet] object TypedOpen:

  def apply[A](plan: Plan[A]): Plan[A] =
    TypedAggregate.opened(plan)
