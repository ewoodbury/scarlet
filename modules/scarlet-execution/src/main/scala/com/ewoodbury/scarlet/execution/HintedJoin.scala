package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.Plan
import com.ewoodbury.scarlet.execution.schema.KernelChoice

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
    case PhysicalOp.Filter(inner, slot, predicate) if tripleSlot(slot) =>
      hashedInner(inner).map(joined => PhysicalOp.Filter(joined, slot, predicate))
    case other => hashedInner(other)

  /**
   * A sort-merge or broadcast of an int inner join, rewritten to a hash join of two exchanges. A
   * hash join that is already two exchanges is not this match.
   */
  def hashedInner(op: PhysicalOp): Option[PhysicalOp] = op match
    case PhysicalOp.TypedJoin(
          PhysicalOp.Exchange(left),
          PhysicalOp.Exchange(right),
          KernelChoice.SortMergeJoin,
          _,
          hint,
        ) =>
      Some(
        PhysicalOp.TypedJoin(
          PhysicalOp.Exchange(left),
          PhysicalOp.Exchange(right),
          KernelChoice.HashJoin,
          None,
          hint,
        ),
      )
    case PhysicalOp.TypedJoin(left, right, KernelChoice.BroadcastJoin, _, hint) =>
      Some(
        PhysicalOp.TypedJoin(
          exchanged(left),
          exchanged(right),
          KernelChoice.HashJoin,
          None,
          hint,
        ),
      )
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
      case AsJoin(left, right, strategy)
          if JoinLowering.acceptsShuffleHash(strategy) ||
            JoinLowering.hintedInnerHashed(strategy) =>
        op match
          case PhysicalOp.TypedJoin(
                PhysicalOp.Exchange(leftOp),
                PhysicalOp.Exchange(rightOp),
                KernelChoice.HashJoin,
                _,
                _,
              ) =>
            Some((left, right, leftOp, rightOp))
          case _ => None
      case _ => None

  /** A sort-merge or broadcast, including one under a filter. The join children are not read. */
  def hintedJoin(op: PhysicalOp): Boolean = op match
    case PhysicalOp.TypedJoin(_, _, KernelChoice.SortMergeJoin, _, _) |
        PhysicalOp.TypedJoin(_, _, KernelChoice.BroadcastJoin, _, _) =>
      true
    case PhysicalOp.Filter(inner, _, _) => hintedJoin(inner)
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
