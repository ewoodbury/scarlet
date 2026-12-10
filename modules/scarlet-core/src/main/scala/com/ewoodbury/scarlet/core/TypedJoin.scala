package com.ewoodbury.scarlet.core

/**
 * A typed pair join stored as [[Rel.Join]].
 *
 * [[JoinPlace.Wide]] stays the column join. A typed place keeps the two child plans as the rel
 * sources. The rel's own children are placeholders. The row scheduler and the typed lowering read
 * the sources, and an outer row join still ignores the hint.
 */
private[scarlet] object TypedJoin:

  def plan[A](
      left: Plan[?],
      right: Plan[?],
      place: JoinPlace,
      hint: Option[JoinHint],
  ): Plan[A] =
    Plan.RelOp(
      Rel.Join(
        Rel.ElemScan(),
        Rel.ElemScan(),
        JoinKey(0),
        JoinKey(0),
        None,
        outer = false,
        place,
        hint,
      ),
      Vector(left, right),
    )

  def strategy(hint: Option[JoinHint]): Option[Plan.JoinStrategy] = hint.map {
    case JoinHint.ShuffleHash => Plan.JoinStrategy.ShuffleHash
    case JoinHint.SortMerge => Plan.JoinStrategy.SortMerge
    case JoinHint.Broadcast => Plan.JoinStrategy.Broadcast
  }
