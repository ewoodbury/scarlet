package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.Plan
import com.ewoodbury.scarlet.execution.schema.KernelChoice

/**
 * One physical node for every typed join class.
 *
 * [[JoinClass.node]] chooses the [[KernelChoice]]. This object builds that choice as
 * [[PhysicalOp.TypedJoin]] and reads it back. Hash and sort-merge wrap both children in
 * [[PhysicalOp.Exchange]]. Broadcast leaves them unwrapped. An inner broadcast records
 * [[PhysicalOp.BuildSide.Right]]. The interpreter uses the stored choice. It does not ask
 * [[JoinCost.preferBroadcast]] again: a stored exchange hides the row count, and a hinted int
 * inner join may already have been rewritten to [[KernelChoice.HashJoin]].
 */
private[execution] object JoinNode:

  /** Key family the kernels already run. Int-long is not the int pair class. */
  private[execution] enum Family:
    case IntPairs, LongPairs, StringPairs, IntLong

  /** Hash, broadcast, or sort-merge. No hint is hash at classification time. */
  private[execution] enum How:
    case Hash, Broadcast, SortMerge

  /**
   * What [[JoinLowering.info]] publishes. Shuffled int joins publish pair distribution. Shuffled
   * long inners publish long-pair distribution. Other shuffled joins publish their own kind. An
   * inner broadcast keeps the probe side. A left or full broadcast keeps the left child. A right
   * broadcast keeps the right child.
   */
  private[execution] enum Publish:
    case HashedPairs
    case HashedLongPairs
    case HashedOwn
    case BroadcastInner(kind: PhysicalOp.Kind)
    case KeepLeft
    case KeepRight

  /** Physical node for a join class. A non-join tag is [[scala.None]]. */
  private[execution] def node(
      choice: KernelChoice,
      left: PhysicalOp,
      right: PhysicalOp,
      hint: Option[Plan.JoinStrategy],
  ): Option[PhysicalOp] =
    if !joins(choice) then None
    else
      val (wrappedLeft, wrappedRight) =
        if broadcast(choice) then (left, right)
        else (PhysicalOp.Exchange(left), PhysicalOp.Exchange(right))
      val side = if innerBroadcast(choice) then Some(PhysicalOp.BuildSide.Right) else None
      Some(PhysicalOp.TypedJoin(wrappedLeft, wrappedRight, choice, side, hint))

  /** Place stored on the choice. A non-join tag throws. */
  private[execution] def place(choice: KernelChoice): JoinClass.Place = route(choice)._1

  /** Output kind of a typed join. A non-join tag throws. */
  private[execution] def outputKind(choice: KernelChoice): PhysicalOp.Kind =
    val (side, _, family) = route(choice)
    (family, side) match
      case (Family.IntPairs, _) => PhysicalOp.Kind.Triples
      case (Family.IntLong, JoinClass.Place.Inner) => PhysicalOp.Kind.IntLongTriples
      case (Family.IntLong, _) => PhysicalOp.Kind.IntLongOuter
      case (Family.LongPairs, JoinClass.Place.Inner) => PhysicalOp.Kind.LongTriples
      case (Family.LongPairs, _) => PhysicalOp.Kind.LongOuter
      case (Family.StringPairs, JoinClass.Place.Inner) => PhysicalOp.Kind.StringTriples
      case (Family.StringPairs, _) => PhysicalOp.Kind.StringOuter

  /** Int inner hash, broadcast, or sort-merge. Outers and other families are not. */
  private[execution] def intInner(choice: KernelChoice): Boolean = choice match
    case KernelChoice.HashJoin | KernelChoice.SortMergeJoin | KernelChoice.BroadcastJoin => true
    case _ => false

  /** Layout publish mode of a typed join. A non-join tag throws. */
  private[execution] def publish(choice: KernelChoice): Publish =
    val (side, how, family) = route(choice)
    (how, family, side) match
      case (How.Hash | How.SortMerge, Family.IntPairs, _) => Publish.HashedPairs
      case (How.Hash | How.SortMerge, Family.LongPairs, JoinClass.Place.Inner) =>
        Publish.HashedLongPairs
      case (How.Hash | How.SortMerge, _, _) => Publish.HashedOwn
      case (How.Broadcast, _, JoinClass.Place.Inner) => Publish.BroadcastInner(outputKind(choice))
      case (How.Broadcast, _, JoinClass.Place.Right) => Publish.KeepRight
      case (How.Broadcast, _, JoinClass.Place.Left | JoinClass.Place.Full) => Publish.KeepLeft

  /**
   * Whether the plan hint may run this choice.
   *
   * [[KernelChoice.HashJoin]] also accepts a sort-merge or broadcast hint, because those int inner
   * nodes are rewritten to a hash join before count and reduce. Every other hash choice accepts
   * only shuffle-hash or no hint. Int, long, and string inner broadcast accept no hint: a small
   * scan lowers to broadcast while the plan hint stays empty. Int-long broadcast and every outer
   * broadcast accept only an explicit broadcast hint. Sort-merge accepts only sort-merge.
   */
  private[execution] def accepts(
      choice: KernelChoice,
      requested: Option[Plan.JoinStrategy],
  ): Boolean =
    val (side, how, family) = route(choice)
    (choice, how) match
      case (KernelChoice.HashJoin, _) =>
        JoinLowering.acceptsShuffleHash(requested) || JoinLowering.hintedInnerHashed(requested)
      case (_, How.Hash) => JoinLowering.acceptsShuffleHash(requested)
      case (_, How.SortMerge) => JoinLowering.acceptsSortMerge(requested)
      case (_, How.Broadcast) if side == JoinClass.Place.Inner && family != Family.IntLong =>
        requested match
          case None | Some(Plan.JoinStrategy.Broadcast) => true
          case Some(Plan.JoinStrategy.ShuffleHash) | Some(Plan.JoinStrategy.SortMerge) => false
      case (_, How.Broadcast) => JoinLowering.acceptsBroadcast(requested)

  /** Place, strategy, and key family. A non-join tag throws. */
  private[execution] def route(choice: KernelChoice): (JoinClass.Place, How, Family) =
    choice match
      case KernelChoice.HashJoin => (JoinClass.Place.Inner, How.Hash, Family.IntPairs)
      case KernelChoice.BroadcastJoin => (JoinClass.Place.Inner, How.Broadcast, Family.IntPairs)
      case KernelChoice.SortMergeJoin => (JoinClass.Place.Inner, How.SortMerge, Family.IntPairs)
      case KernelChoice.HashLeftOuter => (JoinClass.Place.Left, How.Hash, Family.IntPairs)
      case KernelChoice.HashRightOuter => (JoinClass.Place.Right, How.Hash, Family.IntPairs)
      case KernelChoice.HashFullOuter => (JoinClass.Place.Full, How.Hash, Family.IntPairs)
      case KernelChoice.BroadcastLeftOuter =>
        (JoinClass.Place.Left, How.Broadcast, Family.IntPairs)
      case KernelChoice.BroadcastRightOuter =>
        (JoinClass.Place.Right, How.Broadcast, Family.IntPairs)
      case KernelChoice.BroadcastFullOuter =>
        (JoinClass.Place.Full, How.Broadcast, Family.IntPairs)
      case KernelChoice.SortMergeLeftOuter =>
        (JoinClass.Place.Left, How.SortMerge, Family.IntPairs)
      case KernelChoice.SortMergeRightOuter =>
        (JoinClass.Place.Right, How.SortMerge, Family.IntPairs)
      case KernelChoice.SortMergeFullOuter =>
        (JoinClass.Place.Full, How.SortMerge, Family.IntPairs)
      case KernelChoice.LongHashJoin => (JoinClass.Place.Inner, How.Hash, Family.LongPairs)
      case KernelChoice.LongBroadcastJoin =>
        (JoinClass.Place.Inner, How.Broadcast, Family.LongPairs)
      case KernelChoice.LongSortMergeJoin =>
        (JoinClass.Place.Inner, How.SortMerge, Family.LongPairs)
      case KernelChoice.LongHashLeftOuter => (JoinClass.Place.Left, How.Hash, Family.LongPairs)
      case KernelChoice.LongHashRightOuter => (JoinClass.Place.Right, How.Hash, Family.LongPairs)
      case KernelChoice.LongHashFullOuter => (JoinClass.Place.Full, How.Hash, Family.LongPairs)
      case KernelChoice.LongBroadcastLeftOuter =>
        (JoinClass.Place.Left, How.Broadcast, Family.LongPairs)
      case KernelChoice.LongBroadcastRightOuter =>
        (JoinClass.Place.Right, How.Broadcast, Family.LongPairs)
      case KernelChoice.LongBroadcastFullOuter =>
        (JoinClass.Place.Full, How.Broadcast, Family.LongPairs)
      case KernelChoice.LongSortMergeLeftOuter =>
        (JoinClass.Place.Left, How.SortMerge, Family.LongPairs)
      case KernelChoice.LongSortMergeRightOuter =>
        (JoinClass.Place.Right, How.SortMerge, Family.LongPairs)
      case KernelChoice.LongSortMergeFullOuter =>
        (JoinClass.Place.Full, How.SortMerge, Family.LongPairs)
      case KernelChoice.StringHashJoin => (JoinClass.Place.Inner, How.Hash, Family.StringPairs)
      case KernelChoice.StringBroadcastJoin =>
        (JoinClass.Place.Inner, How.Broadcast, Family.StringPairs)
      case KernelChoice.StringSortMergeJoin =>
        (JoinClass.Place.Inner, How.SortMerge, Family.StringPairs)
      case KernelChoice.StringHashLeftOuter =>
        (JoinClass.Place.Left, How.Hash, Family.StringPairs)
      case KernelChoice.StringHashRightOuter =>
        (JoinClass.Place.Right, How.Hash, Family.StringPairs)
      case KernelChoice.StringHashFullOuter =>
        (JoinClass.Place.Full, How.Hash, Family.StringPairs)
      case KernelChoice.StringBroadcastLeftOuter =>
        (JoinClass.Place.Left, How.Broadcast, Family.StringPairs)
      case KernelChoice.StringBroadcastRightOuter =>
        (JoinClass.Place.Right, How.Broadcast, Family.StringPairs)
      case KernelChoice.StringBroadcastFullOuter =>
        (JoinClass.Place.Full, How.Broadcast, Family.StringPairs)
      case KernelChoice.StringSortMergeLeftOuter =>
        (JoinClass.Place.Left, How.SortMerge, Family.StringPairs)
      case KernelChoice.StringSortMergeRightOuter =>
        (JoinClass.Place.Right, How.SortMerge, Family.StringPairs)
      case KernelChoice.StringSortMergeFullOuter =>
        (JoinClass.Place.Full, How.SortMerge, Family.StringPairs)
      case KernelChoice.IntLongHashJoin => (JoinClass.Place.Inner, How.Hash, Family.IntLong)
      case KernelChoice.IntLongBroadcastJoin =>
        (JoinClass.Place.Inner, How.Broadcast, Family.IntLong)
      case KernelChoice.IntLongSortMergeJoin =>
        (JoinClass.Place.Inner, How.SortMerge, Family.IntLong)
      case KernelChoice.IntLongHashLeftOuter => (JoinClass.Place.Left, How.Hash, Family.IntLong)
      case KernelChoice.IntLongHashRightOuter => (JoinClass.Place.Right, How.Hash, Family.IntLong)
      case KernelChoice.IntLongHashFullOuter => (JoinClass.Place.Full, How.Hash, Family.IntLong)
      case KernelChoice.IntLongBroadcastLeftOuter =>
        (JoinClass.Place.Left, How.Broadcast, Family.IntLong)
      case KernelChoice.IntLongBroadcastRightOuter =>
        (JoinClass.Place.Right, How.Broadcast, Family.IntLong)
      case KernelChoice.IntLongBroadcastFullOuter =>
        (JoinClass.Place.Full, How.Broadcast, Family.IntLong)
      case KernelChoice.IntLongSortMergeLeftOuter =>
        (JoinClass.Place.Left, How.SortMerge, Family.IntLong)
      case KernelChoice.IntLongSortMergeRightOuter =>
        (JoinClass.Place.Right, How.SortMerge, Family.IntLong)
      case KernelChoice.IntLongSortMergeFullOuter =>
        (JoinClass.Place.Full, How.SortMerge, Family.IntLong)
      case KernelChoice.IntHashAggregate | KernelChoice.LongHashAggregate |
          KernelChoice.StringHashAggregate | KernelChoice.IntLongProjectSum |
          KernelChoice.IntLongHashAggregate | KernelChoice.CountByKey |
          KernelChoice.CountThroughProbe | KernelChoice.CountSum | KernelChoice.IntExtremum |
          KernelChoice.JoinProbeSum | KernelChoice.SortByIntKey | KernelChoice.SortByIntValueDesc |
          KernelChoice.SortByLongKey | KernelChoice.SortByStringKey |
          KernelChoice.SortByLongValueDesc | KernelChoice.SortByStringValueDesc |
          KernelChoice.SortByIntLongKey | KernelChoice.SortByIntLongValueDesc |
          KernelChoice.GroupByKey | KernelChoice.GroupedDecode | KernelChoice.Dedupe |
          KernelChoice.Scan | KernelChoice.Filter | KernelChoice.Project | KernelChoice.Column |
          KernelChoice.MapValue | KernelChoice.IntLongMapValue | KernelChoice.MapKey |
          KernelChoice.Pipeline | KernelChoice.Union | KernelChoice.Exchange =>
        throw new IllegalStateException(s"${choice.tag} is not a typed join")

  /** Join tags. A new [[KernelChoice]] has to be listed here or in [[route]]. */
  private def joins(choice: KernelChoice): Boolean = choice match
    case KernelChoice.HashJoin | KernelChoice.BroadcastJoin | KernelChoice.SortMergeJoin |
        KernelChoice.HashLeftOuter | KernelChoice.HashRightOuter | KernelChoice.HashFullOuter |
        KernelChoice.BroadcastLeftOuter | KernelChoice.BroadcastRightOuter |
        KernelChoice.BroadcastFullOuter | KernelChoice.SortMergeLeftOuter |
        KernelChoice.SortMergeRightOuter | KernelChoice.SortMergeFullOuter |
        KernelChoice.LongHashJoin | KernelChoice.LongBroadcastJoin |
        KernelChoice.LongSortMergeJoin | KernelChoice.LongHashLeftOuter |
        KernelChoice.LongHashRightOuter | KernelChoice.LongHashFullOuter |
        KernelChoice.LongBroadcastLeftOuter | KernelChoice.LongBroadcastRightOuter |
        KernelChoice.LongBroadcastFullOuter | KernelChoice.LongSortMergeLeftOuter |
        KernelChoice.LongSortMergeRightOuter | KernelChoice.LongSortMergeFullOuter |
        KernelChoice.StringHashJoin | KernelChoice.StringBroadcastJoin |
        KernelChoice.StringSortMergeJoin | KernelChoice.StringHashLeftOuter |
        KernelChoice.StringHashRightOuter | KernelChoice.StringHashFullOuter |
        KernelChoice.StringBroadcastLeftOuter | KernelChoice.StringBroadcastRightOuter |
        KernelChoice.StringBroadcastFullOuter | KernelChoice.StringSortMergeLeftOuter |
        KernelChoice.StringSortMergeRightOuter | KernelChoice.StringSortMergeFullOuter |
        KernelChoice.IntLongHashJoin | KernelChoice.IntLongBroadcastJoin |
        KernelChoice.IntLongSortMergeJoin | KernelChoice.IntLongHashLeftOuter |
        KernelChoice.IntLongHashRightOuter | KernelChoice.IntLongHashFullOuter |
        KernelChoice.IntLongBroadcastLeftOuter | KernelChoice.IntLongBroadcastRightOuter |
        KernelChoice.IntLongBroadcastFullOuter | KernelChoice.IntLongSortMergeLeftOuter |
        KernelChoice.IntLongSortMergeRightOuter | KernelChoice.IntLongSortMergeFullOuter =>
      true
    case KernelChoice.IntHashAggregate | KernelChoice.LongHashAggregate |
        KernelChoice.StringHashAggregate | KernelChoice.IntLongProjectSum |
        KernelChoice.IntLongHashAggregate | KernelChoice.CountByKey |
        KernelChoice.CountThroughProbe | KernelChoice.CountSum | KernelChoice.IntExtremum |
        KernelChoice.JoinProbeSum | KernelChoice.SortByIntKey | KernelChoice.SortByIntValueDesc |
        KernelChoice.SortByLongKey | KernelChoice.SortByStringKey |
        KernelChoice.SortByLongValueDesc | KernelChoice.SortByStringValueDesc |
        KernelChoice.SortByIntLongKey | KernelChoice.SortByIntLongValueDesc |
        KernelChoice.GroupByKey | KernelChoice.GroupedDecode | KernelChoice.Dedupe |
        KernelChoice.Scan | KernelChoice.Filter | KernelChoice.Project | KernelChoice.Column |
        KernelChoice.MapValue | KernelChoice.IntLongMapValue | KernelChoice.MapKey |
        KernelChoice.Pipeline | KernelChoice.Union | KernelChoice.Exchange =>
      false

  private def broadcast(choice: KernelChoice): Boolean = route(choice)._2 == How.Broadcast

  private def innerBroadcast(choice: KernelChoice): Boolean =
    val (side, how, _) = route(choice)
    how == How.Broadcast && side == JoinClass.Place.Inner
