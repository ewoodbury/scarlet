package com.ewoodbury.scarlet.core

/**
 * Opens a typed aggregate, a typed sort, a typed distinct, or a typed set operation at the root.
 *
 * Each family rewrites only that root. A matcher that looks at a child opens that child.
 */
private[scarlet] object TypedOpen:

  def apply[A](plan: Plan[A]): Plan[A] =
    TypedSet.opened(TypedDistinct.opened(TypedSort.opened(TypedAggregate.opened(plan))))
