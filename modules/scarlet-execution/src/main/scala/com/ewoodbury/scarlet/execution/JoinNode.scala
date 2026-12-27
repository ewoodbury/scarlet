package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.internal.Plan
import com.ewoodbury.scarlet.execution.schema.KernelChoice

/**
 * One physical node for every typed join class.
 *
 * [[PlanJoin.node]] chooses the [[KernelChoice]]. This object builds that choice as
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
   * What [[PlanJoin.info]] publishes. Shuffled int joins publish pair distribution. Shuffled long
   * inners publish long-pair distribution. Other shuffled joins publish their own kind. An inner
   * broadcast keeps the probe side. A left or full broadcast keeps the left child. A right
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
  private[execution] def place(choice: KernelChoice): PlanJoin.Place = route(choice)._1

  /** Output kind of a typed join. A non-join tag throws. */
  private[execution] def outputKind(choice: KernelChoice): PhysicalOp.Kind =
    val (side, _, family) = route(choice)
    (family, side) match
      case (Family.IntPairs, _) => PhysicalOp.Kind.Triples
      case (Family.IntLong, PlanJoin.Place.Inner) => PhysicalOp.Kind.IntLongTriples
      case (Family.IntLong, _) => PhysicalOp.Kind.IntLongOuter
      case (Family.LongPairs, PlanJoin.Place.Inner) => PhysicalOp.Kind.LongTriples
      case (Family.LongPairs, _) => PhysicalOp.Kind.LongOuter
      case (Family.StringPairs, PlanJoin.Place.Inner) => PhysicalOp.Kind.StringTriples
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
      case (How.Hash | How.SortMerge, Family.LongPairs, PlanJoin.Place.Inner) =>
        Publish.HashedLongPairs
      case (How.Hash | How.SortMerge, _, _) => Publish.HashedOwn
      case (How.Broadcast, _, PlanJoin.Place.Inner) => Publish.BroadcastInner(outputKind(choice))
      case (How.Broadcast, _, PlanJoin.Place.Right) => Publish.KeepRight
      case (How.Broadcast, _, PlanJoin.Place.Left | PlanJoin.Place.Full) => Publish.KeepLeft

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
        PlanJoin.acceptsShuffleHash(requested) || PlanJoin.hintedInnerHashed(requested)
      case (_, How.Hash) => PlanJoin.acceptsShuffleHash(requested)
      case (_, How.SortMerge) => PlanJoin.acceptsSortMerge(requested)
      case (_, How.Broadcast) if side == PlanJoin.Place.Inner && family != Family.IntLong =>
        requested match
          case None | Some(Plan.JoinStrategy.Broadcast) => true
          case Some(Plan.JoinStrategy.ShuffleHash) | Some(Plan.JoinStrategy.SortMerge) => false
      case (_, How.Broadcast) => PlanJoin.acceptsBroadcast(requested)

  /** Place, strategy, and key family, read from the case name. A non-join tag throws.
   *
   * Case names are `{family}{how}{place}`: the family prefix is `Long`, `String`, `IntLong`,
   * or empty for int pairs; the how is `Hash`, `Broadcast`, or `SortMerge`; the place is
   * `Join` (inner) or `LeftOuter` / `RightOuter` / `FullOuter`. A new join case must follow
   * that scheme, and [[joins]] recognizes it by the same pattern.
   */
  private[execution] def route(choice: KernelChoice): (PlanJoin.Place, How, Family) =
    joins(choice) match
      case false => throw new IllegalStateException(s"${choice.tag} is not a typed join")
      case true =>
        val tag = choice.tag
        val (family, rest) =
          if tag.startsWith("Long") then (Family.LongPairs, tag.drop(4))
          else if tag.startsWith("String") then (Family.StringPairs, tag.drop(6))
          else if tag.startsWith("IntLong") then (Family.IntLong, tag.drop(7))
          else (Family.IntPairs, tag)
        val (how, tail) =
          if rest.startsWith("Hash") then (How.Hash, rest.drop(4))
          else if rest.startsWith("Broadcast") then (How.Broadcast, rest.drop(9))
          else (How.SortMerge, rest.drop(9))
        val side =
          if tail == "Join" then PlanJoin.Place.Inner
          else if tail == "LeftOuter" then PlanJoin.Place.Left
          else if tail == "RightOuter" then PlanJoin.Place.Right
          else PlanJoin.Place.Full
        (side, how, family)

  /** Join tags: `{family}{how}{Join|LeftOuter|RightOuter|FullOuter}`. */
  private def joins(choice: KernelChoice): Boolean =
    val tag = choice.tag
    val rest =
      if tag.startsWith("Long") then tag.drop(4)
      else if tag.startsWith("String") then tag.drop(6)
      else if tag.startsWith("IntLong") then tag.drop(7)
      else if tag.startsWith("Hash") || tag.startsWith("Broadcast") || tag.startsWith("SortMerge")
      then tag
      else return false
    val how =
      if rest.startsWith("Hash") then 4
      else if rest.startsWith("Broadcast") || rest.startsWith("SortMerge") then 9
      else return false
    rest.drop(how) match
      case "Join" | "LeftOuter" | "RightOuter" | "FullOuter" => true
      case _ => false

  private def broadcast(choice: KernelChoice): Boolean = route(choice)._2 == How.Broadcast

  private def innerBroadcast(choice: KernelChoice): Boolean =
    val (side, how, _) = route(choice)
    how == How.Broadcast && side == PlanJoin.Place.Inner
