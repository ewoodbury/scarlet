package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.Plan

/**
 * The hinted int-inner join that count and reduce rewrite before they build an aggregate.
 *
 * One triple-slot filter, then a sort-merge or a broadcast, becomes a hash join of two exchanges.
 * A second filter is not rewritten. Count keeps one key or value slot above the project, and
 * reduce refuses every filter on the int-long project. Those policies stay in the lowerings.
 * Count-through-probe uses [[hashedInner]] and also keeps a hash join that is already two
 * exchanges.
 */
private[execution] object HintedJoin:

  /** At most one triple filter, then the hinted join. The filter predicate is not read. */
  def hashedUnder(op: PhysicalOp): Option[PhysicalOp] = op match
    case PhysicalOp.Filter(inner, slot) if tripleSlot(slot) =>
      hashedInner(inner).map(joined => PhysicalOp.Filter(joined, slot))
    case other => hashedInner(other)

  /**
   * A sort-merge or broadcast of an int inner join, rewritten to a hash join of two exchanges. A
   * hash join that is already two exchanges is not this match.
   */
  def hashedInner(op: PhysicalOp): Option[PhysicalOp] = op match
    case PhysicalOp.SortMergeJoin(PhysicalOp.Exchange(left), PhysicalOp.Exchange(right)) =>
      Some(PhysicalOp.HashJoin(PhysicalOp.Exchange(left), PhysicalOp.Exchange(right)))
    case PhysicalOp.BroadcastJoin(left, right, _) =>
      Some(PhysicalOp.HashJoin(exchanged(left), exchanged(right)))
    case _ => None

  /**
   * Hash join of two exchanges. The or covers every current strategy. A filter above the join is
   * not this match, and [[MatchCount]] stays on shuffle-hash alone.
   */
  def exchangedJoin(
      plan: Plan[_],
      op: PhysicalOp,
  ): Option[(Plan[_], Plan[_], PhysicalOp, PhysicalOp)] =
    plan match
      case Plan.JoinOp(left, right, strategy)
          if JoinLowering.acceptsShuffleHash(strategy) ||
            JoinLowering.hintedInnerHashed(strategy) =>
        op match
          case PhysicalOp.HashJoin(
                PhysicalOp.Exchange(leftOp),
                PhysicalOp.Exchange(rightOp),
              ) =>
            Some((left, right, leftOp, rightOp))
          case _ => None
      case _ => None

  /** A sort-merge or broadcast, including one under a filter. The join children are not read. */
  def hintedJoin(op: PhysicalOp): Boolean = op match
    case PhysicalOp.SortMergeJoin(_, _) | PhysicalOp.BroadcastJoin(_, _, _) => true
    case PhysicalOp.Filter(inner, _) => hintedJoin(inner)
    case _ => false

  private def tripleSlot(slot: PhysicalOp.Slot): Boolean = slot match
    case PhysicalOp.Slot.TripleKey | PhysicalOp.Slot.TripleLeftValue |
        PhysicalOp.Slot.TripleRightValue | PhysicalOp.Slot.TripleRow =>
      true
    case PhysicalOp.Slot.Element | PhysicalOp.Slot.Row | PhysicalOp.Slot.Key |
        PhysicalOp.Slot.Value =>
      false

  private def exchanged(op: PhysicalOp): PhysicalOp = op match
    case present: PhysicalOp.Exchange => present
    case other => PhysicalOp.Exchange(other)
