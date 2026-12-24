package com.ewoodbury.scarlet.core.internal

/**
 * A typed sort stored as [[Rel.Sort]].
 *
 * The child plan is the rel source. The rel input is a placeholder, the same way a typed aggregate
 * stores [[Rel.ElemScan]]. Wide SQL sorts leave the kind unset. The row stage and the columnar
 * planner match this rel. There is no second plan node.
 */
private[scarlet] object TypedSort:

  def plan[A](source: Plan[?], kind: SortKind): Plan[A] =
    Plan.RelOp(
      Rel.Sort(Rel.ElemScan(), Vector.empty, Some(kind)),
      Vector(source),
    )
