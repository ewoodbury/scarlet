package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.{AggKind, JoinPlace, Plan, Rel}
import com.ewoodbury.scarlet.execution.PlanInfo.{Operator, ReducerWitness}
import com.ewoodbury.scarlet.execution.schema.*

/**
 * The join planner: class choice from the key column types and the strategy hint, the join node
 * builds, the lowering of inner and outer joins, and the hinted int-inner rewrite that count and
 * reduce use before they build an aggregate. Each join asks the same kernel choices as before.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Throw",
  ),
)
private[execution] object PlanJoin:
  private[execution] def isJoin(plan: Plan[_]): Boolean = plan match
    case Plan.RelOp(Rel.Join(_, _, _, _, _, _, place, _), _) if place != JoinPlace.Wide => true
    case _ => false

  private[execution] def lower(
      plan: Plan[_],
      lowerChild: Plan[_] => Option[PhysicalOp],
  ): Option[PhysicalOp] = plan match
    case AsPlaced(place, left, right, strategy) =>
      assemble(plan, left, right, strategy, place, lowerChild)
    case _ => refusePlan(plan)

  /**
   * Both children lowered, and [[PlanJoin.choose]] named a class. A missing child keeps that
   * child's note. Two lowered children with no class are a kind mismatch.
   */
  private def assemble(
      plan: Plan[_],
      left: Plan[_],
      right: Plan[_],
      strategy: Option[Plan.JoinStrategy],
      place: Place,
      lowerChild: Plan[_] => Option[PhysicalOp],
  ): Option[PhysicalOp] =
    (lowerChild(left), lowerChild(right)) match
      case (Some(leftOp), Some(rightOp)) =>
        // An unhinted inner join broadcasts when the right side is small enough. An outer join,
        // a named hint, and an unknown count keep the strategy the caller passed.
        val chosen = strategy match
          case None if place == Place.Inner && JoinCost.preferBroadcast(rightOp) =>
            Some(Plan.JoinStrategy.Broadcast)
          case other => other
        built(leftOp, rightOp, chosen, strategy, place).orElse(
          refuseKinds(plan, leftOp.kind, rightOp.kind),
        )
      case _ => refuseChild(plan)

  /**
   * Class for two children that share a pair kind. The key type is read from each child's columns.
   * An [[NullPolicy.Absence]] column is an outer result and is not a key.
   */
  private def built(
      left: PhysicalOp,
      right: PhysicalOp,
      strategy: Option[Plan.JoinStrategy],
      hint: Option[Plan.JoinStrategy],
      place: Place,
  ): Option[PhysicalOp] =
    if (intLongPairs(left) && intLongPairs(right)) then
      intLongInner(strategy, place)
        .flatMap(choice => build(choice, left, right, hint))
    else
      (keyOf(left), keyOf(right)) match
        case (Some(leftKey), Some(rightKey)) if samePair(left.kind, right.kind) =>
          choose(leftKey, rightKey, left.kind, strategy, place)
            .flatMap(choice => build(choice, left, right, hint))
        case _ => None

  /** The widening, including a filter or a `Long => Long` map of it. Not a triple project. */
  private def intLongPairs(op: PhysicalOp): Boolean = KindTable.known(op) match
    case Output.IntLongPairs(_) => true
    case Output.Columns(_) | Output.Opaque(_) => false

  /** First column, when every column is present or nullable. Absence is an outer partner. */
  private def keyOf(op: PhysicalOp): Option[ColumnType] = KindTable.known(op) match
    case Output.Columns(key +: rest) if !absent(key) && !rest.exists(absent) =>
      Some(key.columnType)
    case Output.Columns(_) | Output.IntLongPairs(_) | Output.Opaque(_) => None

  private def absent(column: ColumnLayout): Boolean = column.nullPolicy match
    case NullPolicy.Absence => true
    case NullPolicy.Present | NullPolicy.Nullable => false

  /** Both children are the same pair kind the joins already run. */
  private def samePair(left: PhysicalOp.Kind, right: PhysicalOp.Kind): Boolean =
    (left, right) match
      case (PhysicalOp.Kind.Pairs, PhysicalOp.Kind.Pairs) => true
      case (PhysicalOp.Kind.LongPairs, PhysicalOp.Kind.LongPairs) => true
      case (PhysicalOp.Kind.StringPairs, PhysicalOp.Kind.StringPairs) => true
      case _ => false

  /** Kind mismatch. Both children lowered. */
  private def refuseKinds(
      plan: Plan[_],
      left: PhysicalOp.Kind,
      right: PhysicalOp.Kind,
  ): Option[PhysicalOp] =
    LoweringTrace.note(plan, left, right, "JoinLowering")
    None

  /** A child did not lower. Keeps that child's note when it recorded one. */
  private def refuseChild(plan: Plan[_]): Option[PhysicalOp] =
    LoweringTrace.noteIfEmpty(plan, "JoinLowering")
    None

  /** This join shape has no columnar kernel. */
  private def refusePlan(plan: Plan[_]): Option[PhysicalOp] =
    LoweringTrace.note(plan, "JoinLowering")
    None

  /** Shuffle-hash, including a join with no hint. Broadcast is a different physical node. */
  private[execution] def acceptsShuffleHash(strategy: Option[Plan.JoinStrategy]): Boolean =
    strategy match
      case None | Some(Plan.JoinStrategy.ShuffleHash) => true
      case Some(Plan.JoinStrategy.Broadcast) | Some(Plan.JoinStrategy.SortMerge) => false

  /** Explicit broadcast hint. No hint stays on [[acceptsShuffleHash]]. */
  private[execution] def acceptsBroadcast(strategy: Option[Plan.JoinStrategy]): Boolean =
    strategy.contains(Plan.JoinStrategy.Broadcast)

  /** Explicit sort-merge hint. No hint stays on [[acceptsShuffleHash]]. */
  private[execution] def acceptsSortMerge(strategy: Option[Plan.JoinStrategy]): Boolean =
    strategy.contains(Plan.JoinStrategy.SortMerge)

  /**
   * Sort-merge or broadcast on a [[PhysicalOp.HashJoin]] of two exchanges.
   *
   * Not [[acceptsShuffleHash]], and not its complement: no hint and shuffle-hash stay on that
   * predicate. Collect of these hints still lowers to [[PhysicalOp.SortMergeJoin]] and
   * [[PhysicalOp.BroadcastJoin]]. [[PlanAggregate.reduce]] and [[PlanAggregate.count]] build the
   * hash-join node under a triple project. [[countThroughProbe]] builds that same hash join for an
   * unmapped count, with no project.
   */
  private[execution] def hintedInnerHashed(strategy: Option[Plan.JoinStrategy]): Boolean =
    strategy match
      case Some(Plan.JoinStrategy.SortMerge) | Some(Plan.JoinStrategy.Broadcast) => true
      case None | Some(Plan.JoinStrategy.ShuffleHash) => false

  /**
   * Layout of a join. Aggregates, scans, and exchanges stay in [[ColumnarPlanner.infoOf]]. A
   * broadcast join keeps the probe side's distribution and replaces the layout. Moved here so
   * [[ColumnarPlanner]] stays inside its line cap.
   */
  private[execution] def info(
      op: PhysicalOp,
      child: PhysicalOp => PartitioningInfo,
      layout: PhysicalOp.Kind => Layout,
      hashed: PhysicalOp.Kind => PartitioningInfo,
  ): PartitioningInfo = op match
    case PhysicalOp.TypedJoin(left, right, choice, buildSide, _) =>
      JoinNode.publish(choice) match
        case JoinNode.Publish.HashedPairs => hashed(PhysicalOp.Kind.Pairs)
        case JoinNode.Publish.HashedLongPairs => hashed(PhysicalOp.Kind.LongPairs)
        case JoinNode.Publish.HashedOwn => hashed(op.kind)
        case JoinNode.Publish.BroadcastInner(kind) =>
          val side = buildSide match
            case Some(found) => found
            case None =>
              throw new IllegalStateException(s"${op.shape} is not a join layout")
          broadcastProbe(left, right, side, kind, child, layout)
        // Left and full keep the left child's distribution. Right keeps the right child's.
        case JoinNode.Publish.KeepLeft =>
          child(broadcastChild(op, takeRight = false)).copy(layout = layout(op.kind))
        case JoinNode.Publish.KeepRight =>
          child(broadcastChild(op, takeRight = true)).copy(layout = layout(op.kind))
    case other =>
      throw new IllegalStateException(s"${other.shape} is not a join layout")

  private def broadcastProbe(
      left: PhysicalOp,
      right: PhysicalOp,
      buildSide: PhysicalOp.BuildSide,
      kind: PhysicalOp.Kind,
      child: PhysicalOp => PartitioningInfo,
      layout: PhysicalOp.Kind => Layout,
  ): PartitioningInfo =
    val probe = buildSide match
      case PhysicalOp.BuildSide.Right => left
      case PhysicalOp.BuildSide.Left => right
    child(probe).copy(layout = layout(kind))

  /** Left and full broadcast outers read the left child. Right reads the right child. */
  private def broadcastChild(op: PhysicalOp, takeRight: Boolean): PhysicalOp =
    op.children match
      case left :: right :: Nil =>
        if takeRight then right else left
      case _ =>
        throw new IllegalStateException(s"${op.shape} is not a join layout")

  /** Inner join, or the outer side the kernels already build. */
  private[execution] enum Place:
    case Inner, Left, Right, Full

  private enum Family:
    case IntKey, LongKey, StringKey

  private enum Hint:
    case Hash, Broadcast, SortMerge

  /**
   * Join class for `leftKey` and `rightKey`.
   *
   * `kind` admits a pair the kernels already run. It does not select int, long, or string.
   * `strategy` is the hint those joins already honor. `place` is inner or an outer side.
   */
  private[execution] def choose(
      leftKey: ColumnType,
      rightKey: ColumnType,
      kind: PhysicalOp.Kind,
      strategy: Option[Plan.JoinStrategy],
      place: Place,
  ): Option[KernelChoice] =
    if !PairKinds.accepts(kind) || !agreed(leftKey, rightKey) then None
    else family(leftKey).map(keyFamily => node(keyFamily, hint(strategy), place))

  /** Physical node for a class [[choose]] returned. A non-join tag is [[scala.None]]. */
  private[execution] def build(
      choice: KernelChoice,
      left: PhysicalOp,
      right: PhysicalOp,
      hint: Option[Plan.JoinStrategy],
  ): Option[PhysicalOp] =
    JoinNode.node(choice, left, right, hint)

  /**
   * Join of two int-long pairs. The caller already checked both children.
   *
   * No hint and shuffle-hash use the hash nodes. Broadcast and sort-merge use their own nodes.
   * This is not [[choose]]: an `Int32` key on [[PhysicalOp.Kind.Pairs]] would build the int hash
   * join and read the long as an int.
   */
  private[execution] def intLongInner(
      strategy: Option[Plan.JoinStrategy],
      place: Place,
  ): Option[KernelChoice] =
    (hint(strategy), place) match
      case (Hint.Hash, Place.Inner) => Some(KernelChoice.IntLongHashJoin)
      case (Hint.Hash, Place.Left) => Some(KernelChoice.IntLongHashLeftOuter)
      case (Hint.Hash, Place.Right) => Some(KernelChoice.IntLongHashRightOuter)
      case (Hint.Hash, Place.Full) => Some(KernelChoice.IntLongHashFullOuter)
      case (Hint.Broadcast, Place.Inner) => Some(KernelChoice.IntLongBroadcastJoin)
      case (Hint.Broadcast, Place.Left) => Some(KernelChoice.IntLongBroadcastLeftOuter)
      case (Hint.Broadcast, Place.Right) => Some(KernelChoice.IntLongBroadcastRightOuter)
      case (Hint.Broadcast, Place.Full) => Some(KernelChoice.IntLongBroadcastFullOuter)
      case (Hint.SortMerge, Place.Inner) => Some(KernelChoice.IntLongSortMergeJoin)
      case (Hint.SortMerge, Place.Left) => Some(KernelChoice.IntLongSortMergeLeftOuter)
      case (Hint.SortMerge, Place.Right) => Some(KernelChoice.IntLongSortMergeRightOuter)
      case (Hint.SortMerge, Place.Full) => Some(KernelChoice.IntLongSortMergeFullOuter)

  private def agreed(left: ColumnType, right: ColumnType): Boolean = (left, right) match
    case (ColumnType.Int32, ColumnType.Int32) | (ColumnType.Int64, ColumnType.Int64) |
        (ColumnType.Float64, ColumnType.Float64) | (ColumnType.Bool, ColumnType.Bool) |
        (ColumnType.Utf8Dict, ColumnType.Utf8Dict) =>
      true
    case _ => false

  /** Key families that already have a join class. Float and bool do not. */
  private def family(key: ColumnType): Option[Family] = key match
    case ColumnType.Int32 => Some(Family.IntKey)
    case ColumnType.Int64 => Some(Family.LongKey)
    case ColumnType.Utf8Dict => Some(Family.StringKey)
    case ColumnType.Float64 | ColumnType.Bool | ColumnType.Float32 => None

  /** No hint and shuffle-hash are the hash class. Broadcast and sort-merge stay separate. */
  private def hint(strategy: Option[Plan.JoinStrategy]): Hint = strategy match
    case None | Some(Plan.JoinStrategy.ShuffleHash) => Hint.Hash
    case Some(Plan.JoinStrategy.Broadcast) => Hint.Broadcast
    case Some(Plan.JoinStrategy.SortMerge) => Hint.SortMerge

  private def node(keyFamily: Family, hint: Hint, place: Place): KernelChoice =
    (keyFamily, hint, place) match
      case (Family.IntKey, Hint.Hash, Place.Inner) => KernelChoice.HashJoin
      case (Family.IntKey, Hint.Broadcast, Place.Inner) => KernelChoice.BroadcastJoin
      case (Family.IntKey, Hint.SortMerge, Place.Inner) => KernelChoice.SortMergeJoin
      case (Family.IntKey, Hint.Hash, Place.Left) => KernelChoice.HashLeftOuter
      case (Family.IntKey, Hint.Hash, Place.Right) => KernelChoice.HashRightOuter
      case (Family.IntKey, Hint.Hash, Place.Full) => KernelChoice.HashFullOuter
      case (Family.IntKey, Hint.Broadcast, Place.Left) => KernelChoice.BroadcastLeftOuter
      case (Family.IntKey, Hint.Broadcast, Place.Right) => KernelChoice.BroadcastRightOuter
      case (Family.IntKey, Hint.Broadcast, Place.Full) => KernelChoice.BroadcastFullOuter
      case (Family.IntKey, Hint.SortMerge, Place.Left) => KernelChoice.SortMergeLeftOuter
      case (Family.IntKey, Hint.SortMerge, Place.Right) => KernelChoice.SortMergeRightOuter
      case (Family.IntKey, Hint.SortMerge, Place.Full) => KernelChoice.SortMergeFullOuter
      case (Family.LongKey, Hint.Hash, Place.Inner) => KernelChoice.LongHashJoin
      case (Family.LongKey, Hint.Broadcast, Place.Inner) => KernelChoice.LongBroadcastJoin
      case (Family.LongKey, Hint.SortMerge, Place.Inner) => KernelChoice.LongSortMergeJoin
      case (Family.LongKey, Hint.Hash, Place.Left) => KernelChoice.LongHashLeftOuter
      case (Family.LongKey, Hint.Hash, Place.Right) => KernelChoice.LongHashRightOuter
      case (Family.LongKey, Hint.Hash, Place.Full) => KernelChoice.LongHashFullOuter
      case (Family.LongKey, Hint.Broadcast, Place.Left) => KernelChoice.LongBroadcastLeftOuter
      case (Family.LongKey, Hint.Broadcast, Place.Right) => KernelChoice.LongBroadcastRightOuter
      case (Family.LongKey, Hint.Broadcast, Place.Full) => KernelChoice.LongBroadcastFullOuter
      case (Family.LongKey, Hint.SortMerge, Place.Left) => KernelChoice.LongSortMergeLeftOuter
      case (Family.LongKey, Hint.SortMerge, Place.Right) => KernelChoice.LongSortMergeRightOuter
      case (Family.LongKey, Hint.SortMerge, Place.Full) => KernelChoice.LongSortMergeFullOuter
      case (Family.StringKey, Hint.Hash, Place.Inner) => KernelChoice.StringHashJoin
      case (Family.StringKey, Hint.Broadcast, Place.Inner) => KernelChoice.StringBroadcastJoin
      case (Family.StringKey, Hint.SortMerge, Place.Inner) => KernelChoice.StringSortMergeJoin
      case (Family.StringKey, Hint.Hash, Place.Left) => KernelChoice.StringHashLeftOuter
      case (Family.StringKey, Hint.Hash, Place.Right) => KernelChoice.StringHashRightOuter
      case (Family.StringKey, Hint.Hash, Place.Full) => KernelChoice.StringHashFullOuter
      case (Family.StringKey, Hint.Broadcast, Place.Left) =>
        KernelChoice.StringBroadcastLeftOuter
      case (Family.StringKey, Hint.Broadcast, Place.Right) =>
        KernelChoice.StringBroadcastRightOuter
      case (Family.StringKey, Hint.Broadcast, Place.Full) =>
        KernelChoice.StringBroadcastFullOuter
      case (Family.StringKey, Hint.SortMerge, Place.Left) =>
        KernelChoice.StringSortMergeLeftOuter
      case (Family.StringKey, Hint.SortMerge, Place.Right) =>
        KernelChoice.StringSortMergeRightOuter
      case (Family.StringKey, Hint.SortMerge, Place.Full) =>
        KernelChoice.StringSortMergeFullOuter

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
  def exchangedJoin(op: PhysicalOp): Option[(PhysicalOp, PhysicalOp)] = op match
    case PhysicalOp.TypedJoin(
          PhysicalOp.Exchange(leftOp),
          PhysicalOp.Exchange(rightOp),
          KernelChoice.HashJoin,
          _,
          _,
        ) =>
      Some((leftOp, rightOp))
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

  // Count through a probe (formerly JoinAggregateBinding).

  /**
   * Count through the probe when the binder tags `child` [[KernelChoice.CountThroughProbe]].
   *
   * `child` is the lowered join. The selection on this [[Bound]] is empty: a slot above the join
   * stays on the child [[PlanAggregate.count]] sees, and this does not drop it.
   */
  def countThroughProbe(child: PhysicalOp): Option[PhysicalOp] =
    val bound = PlanInfo.Bound.of(child, Vector.empty, ReducerWitness.NotApplicable)
    probeChoice(bound) match
      case Some(KernelChoice.CountThroughProbe) =>
        probeHashed(child).map(PhysicalOp.Agg(_, AggForm.CountByKey, AggKind.CountByKey))
      case _ => None

  /** Tag [[PlanInfo]] returns for a join [[Bound]]. [[Output.Opaque]] is no tag. */
  private def probeChoice(bound: PlanInfo.Bound): Option[KernelChoice] = bound.output match
    case Output.Columns(columns) =>
      PlanInfo.choose(
        columns,
        Operator.CountByKey,
        bound.reducer,
        PlanInfo.Bound.nulls(bound),
        PlanInfo.Bound.side(bound),
      )
    case Output.IntLongPairs(_) | Output.Opaque(_) => None

  /**
   * An int inner hash join of two exchanges, or a hinted sort-merge or broadcast rewritten to one.
   *
   * A filter above the join does not match, so the predicate is not dropped. One side that is not
   * an exchange does not match. Outer classes do not match; the binder already refused them from
   * [[com.ewoodbury.scarlet.execution.schema.NullPolicy.Absence]].
   */
  private def probeHashed(op: PhysicalOp): Option[PhysicalOp] = op match
    case join @ PhysicalOp.TypedJoin(
          PhysicalOp.Exchange(_),
          PhysicalOp.Exchange(_),
          KernelChoice.HashJoin,
          _,
          _,
        ) =>
      Some(join)
    case other => hashedInner(other)

  // Binder table rows for this family, asked through [[PlanInfo.choose]].
  /**
   * `(Int32, Int32, Int32)` under [[NullPolicy.Present]] or [[NullPolicy.Nullable]].
   *
   * [[NullPolicy.Absence]] does not match. [[declined]] already refused that column, so an outer
   * join is not a missing arm of this match.
   */
  private[execution] def intJoin(layout: Vector[ColumnLayout]): Boolean = layout match
    case Vector(key, left, right) =>
      intColumn(key) && intColumn(left) && intColumn(right)
    case _ => false

  private[execution] def intColumn(column: ColumnLayout): Boolean =
    (column.columnType, column.nullPolicy) match
      case (ColumnType.Int32, NullPolicy.Present) => true
      case (ColumnType.Int32, NullPolicy.Nullable) => true
      case (ColumnType.Int32, NullPolicy.Absence) => false
      case (ColumnType.Int64, _) | (ColumnType.Float64, _) | (ColumnType.Float32, _) |
          (ColumnType.Bool, _) | (ColumnType.Utf8Dict, _) =>
        false

  /** `countByKey` of the three int columns. `reduceByKey` of a join is not a project sum. */
  private[execution] def probeCountTag(operator: Operator): Option[KernelChoice] = operator match
    case Operator.CountByKey => Some(KernelChoice.CountThroughProbe)
    case Operator.ReduceByKey | Operator.CountSumByKey | Operator.MapValues |
        Operator.IntLongMapValue | Operator.TupleMap | Operator.SortByIntKey |
        Operator.SortByIntValueDesc | Operator.SortByLongKey | Operator.SortByStringKey |
        Operator.SortByLongValueDesc | Operator.SortByStringValueDesc | Operator.GroupByKey |
        Operator.Distinct | Operator.Keys | Operator.Values | Operator.Filter |
        Operator.FilterKeys | Operator.FilterValues | Operator.Project | Operator.Pipeline |
        Operator.Union | Operator.ExtremumByKey =>
      None
