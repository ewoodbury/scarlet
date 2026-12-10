package com.ewoodbury.scarlet.core

/**
 * Opens a typed aggregate or a typed sort at the root.
 *
 * Either family rewrites only that root. A matcher that looks at a child opens that child.
 */
private[scarlet] object TypedOpen:

  def apply[A](plan: Plan[A]): Plan[A] =
    TypedSort.opened(TypedAggregate.opened(plan))
