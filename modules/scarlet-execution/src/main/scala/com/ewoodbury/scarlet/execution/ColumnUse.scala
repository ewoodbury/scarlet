package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.Plan

/**
 * Ordinals a pair or triple scan has to encode.
 *
 * The walk starts at every ordinal of the root kind. Child demand is the parent set union the
 * ordinals this node reads. A projection replaces that set, including a projection that is not the
 * root. A map over a pair or a triple is opaque and reads every ordinal of that input. A node this
 * walk cannot follow demands every ordinal of its kind, which is wider than the true set and still
 * correct. One column is the optimization. [[SourceEncode.encodePairs]] and the long-pair encode
 * read that set. Grouped sum and the absence-preserving copy do not.
 */
private[execution] object ColumnUse:

  /** Ordinals to encode at the scan. `0` is the key, `1` the value, `2` the right join value. */
  def ordinals(plan: Plan[_], op: PhysicalOp): Set[Int] =
    walk(plan, op, fullWidth(op))

  private def walk(plan: Plan[_], op: PhysicalOp, parent: Set[Int]): Set[Int] = (plan, op) match
    case (Plan.Source(_, _), _: PhysicalOp.Scan) => parent
    case (Plan.KeysOp(source), PhysicalOp.Column(child, 0)) =>
      walk(source, child, Set(0))
    case (Plan.ValuesOp(source), PhysicalOp.Column(child, 1)) =>
      walk(source, child, Set(1))
    case (_, PhysicalOp.Column(child, ordinal)) =>
      planChild(plan).fold(fullWidth(op))(source => walk(source, child, Set(ordinal)))
    case (Plan.FilterKeysOp(source, _), PhysicalOp.Filter(child, PhysicalOp.Slot.Key)) =>
      walk(source, child, parent union Set(0))
    case (Plan.FilterValuesOp(source, _), PhysicalOp.Filter(child, PhysicalOp.Slot.Value)) =>
      walk(source, child, parent union Set(1))
    case (Plan.FilterOp(source, _), PhysicalOp.Filter(child, slot)) =>
      walk(source, child, parent union slotDemand(slot))
    case (Plan.MapValuesOp(source, _), PhysicalOp.MapValue(child)) =>
      walk(source, child, parent union Set(0, 1))
    case (Plan.MapValuesOp(source, _), PhysicalOp.IntLongMapValue(child)) =>
      walk(source, child, parent union Set(0, 1))
    case (Plan.MapIntKeyOp(source, _), PhysicalOp.MapKey(child)) =>
      // The key is always read. A values-only parent still has to encode column 0.
      walk(source, child, parent union Set(0))
    case (Plan.MapOp(source, _), PhysicalOp.Project(child)) =>
      // The mapper sees the whole input record. An element project reads no pair ordinal.
      walk(source, child, parent union consumedOrdinals(child.kind))
    case (Plan.UnionOp(left, right), PhysicalOp.Union(leftOp, rightOp)) =>
      walk(left, leftOp, parent) union walk(right, rightOp, parent)
    case (Plan.DistinctOp(source), PhysicalOp.Dedupe(child)) =>
      walk(source, child, parent)
    case (Plan.DistinctOp(source), PhysicalOp.WideDistinct(child)) =>
      walk(source, child, parent)
    case (Plan.IntersectOp(left, right, _), PhysicalOp.WideIntersect(leftOp, rightOp, _)) =>
      walk(left, leftOp, parent) union walk(right, rightOp, parent)
    case (Plan.ExceptOp(left, right, _), PhysicalOp.WideExcept(leftOp, rightOp, _)) =>
      walk(left, leftOp, parent) union walk(right, rightOp, parent)
    case (
          Plan.WindowOp(source, partitions, keys, _, _),
          PhysicalOp.WideWindow(child, _, _, _, _),
        ) =>
      walk(source, child, parent ++ partitions.toSet ++ keys.map(_.ordinal).toSet)
    case (logical, PhysicalOp.Pipeline(child, length)) =>
      val (source, steps) = ColumnarPlanner.elementSteps(logical, length)
      // elementSteps collects a MapOp with no element-type check, so a pipeline over pairs keeps
      // every input ordinal. A short step list is a malformed tree and uses the same full width.
      if (steps.length < length) then fullWidth(op)
      else walk(source, child, parent union consumedOrdinals(child.kind))
    case (plan, PhysicalOp.Exchange(child)) =>
      walk(plan, child, parent union Set(0, 1))
    case (Plan.ReduceByKeyOp(source, _), PhysicalOp.HashAggregate(child, _)) =>
      walk(source, child, parent union Set(0, 1))
    case (Plan.ReduceByKeyOp(source, _), PhysicalOp.LongHashAggregate(child)) =>
      walk(source, child, parent union Set(0, 1))
    case (Plan.ReduceByKeyOp(source, _), PhysicalOp.StringHashAggregate(child)) =>
      walk(source, child, parent union Set(0, 1))
    case (Plan.ReduceByKeyOp(source, _), PhysicalOp.IntLongHashAggregate(child)) =>
      walk(source, child, parent union Set(0, 1))
    case (
          Plan.ReduceByKeyOp(Plan.MapOp(Plan.JoinOp(left, right, _), _), _),
          PhysicalOp.JoinProbeSum(leftOp, rightOp, _),
        ) =>
      walk(left, leftOp, Set(0, 1)) union walk(right, rightOp, Set(0, 1))
    case (Plan.GroupByKeyOp(source), PhysicalOp.GroupByKey(child)) =>
      walk(source, child, parent union Set(0, 1))
    case (
          Plan.GroupByKeyOp(source),
          PhysicalOp.CountByKey(PhysicalOp.Exchange(child)),
        ) =>
      // Keys of the group read the key column only. Skip the exchange's pair demand so a bare
      // scan does not encode values. A value filter below still unions ordinal 1.
      walk(source, child, parent union Set(0))
    case (Plan.CountByKeyOp(source), PhysicalOp.CountByKey(child)) =>
      walk(source, child, parent union Set(0, 1))
    case (Plan.CountSumByKeyOp(source), PhysicalOp.CountSum(child)) =>
      walk(source, child, parent union Set(0, 1))
    case (Plan.CountSumByLongKeyOp(source), PhysicalOp.LongCountSum(child)) =>
      walk(source, child, parent union Set(0, 1))
    case (Plan.CountSumByStringKeyOp(source), PhysicalOp.StringCountSum(child)) =>
      walk(source, child, parent union Set(0, 1))
    case (Plan.CountSumByIntLongKeyOp(source), PhysicalOp.IntLongCountSum(child)) =>
      walk(source, child, parent union Set(0, 1))
    case (Plan.ExtremumByKeyOp(source, _), PhysicalOp.IntExtremum(child, _)) =>
      walk(source, child, parent union Set(0, 1))
    case (Plan.SortByIntKeyOp(source), PhysicalOp.SortByIntKey(child)) =>
      walk(source, child, parent union Set(0, 1))
    case (Plan.SortByIntValueDescOp(source), PhysicalOp.SortByIntValueDesc(child)) =>
      walk(source, child, parent union Set(0, 1))
    case (Plan.SortByLongKeyOp(source), PhysicalOp.SortByLongKey(child)) =>
      walk(source, child, parent union Set(0, 1))
    case (Plan.SortByStringKeyOp(source), PhysicalOp.SortByStringKey(child)) =>
      walk(source, child, parent union Set(0, 1))
    case (Plan.SortByLongValueDescOp(source), PhysicalOp.SortByLongValueDesc(child)) =>
      walk(source, child, parent union Set(0, 1))
    case (Plan.SortByStringValueDescOp(source), PhysicalOp.SortByStringValueDesc(child)) =>
      walk(source, child, parent union Set(0, 1))
    case (Plan.SortByIntLongKeyOp(source), PhysicalOp.SortByIntLongKey(child)) =>
      walk(source, child, parent union Set(0, 1))
    case (Plan.SortByIntLongValueDescOp(source), PhysicalOp.SortByIntLongValueDesc(child)) =>
      walk(source, child, parent union Set(0, 1))
    case _ =>
      joinSides(plan, op) match
        case Some((left, leftOp, right, rightOp)) =>
          // A join reads both columns of each pair input. A triple slot above the join does not
          // replace that demand with the slot's ordinal.
          walk(left, leftOp, Set(0, 1)) union walk(right, rightOp, Set(0, 1))
        case None =>
          fullWidth(op)

  /**
   * Ordinals an opaque map reads from `kind`. Element columns are not pair ordinals, so an int,
   * long, float, boolean, or string map adds nothing.
   */
  private def consumedOrdinals(kind: PhysicalOp.Kind): Set[Int] = kind match
    case PhysicalOp.Kind.Pairs | PhysicalOp.Kind.LongPairs | PhysicalOp.Kind.LongCounts |
        PhysicalOp.Kind.StringPairs | PhysicalOp.Kind.GroupedInts |
        PhysicalOp.Kind.GroupedStrings | PhysicalOp.Kind.GroupedLongs |
        PhysicalOp.Kind.IntLongSums | PhysicalOp.Kind.GroupedIntLongs =>
      Set(0, 1)
    case PhysicalOp.Kind.Triples | PhysicalOp.Kind.LongTriples | PhysicalOp.Kind.StringTriples |
        PhysicalOp.Kind.LongOuter | PhysicalOp.Kind.StringOuter | PhysicalOp.Kind.CountSums |
        PhysicalOp.Kind.LongCountSums | PhysicalOp.Kind.StringCountSums |
        PhysicalOp.Kind.IntLongTriples | PhysicalOp.Kind.IntLongOuter =>
      Set(0, 1, 2)
    case PhysicalOp.Kind.Ints | PhysicalOp.Kind.Longs | PhysicalOp.Kind.Floats |
        PhysicalOp.Kind.Strings | PhysicalOp.Kind.Bools | PhysicalOp.Kind.Float32s |
        PhysicalOp.Kind.Columns =>
      Set.empty[Int]

  private def slotDemand(slot: PhysicalOp.Slot): Set[Int] = slot match
    case PhysicalOp.Slot.Element => Set.empty[Int]
    case PhysicalOp.Slot.Key => Set(0)
    case PhysicalOp.Slot.Value => Set(1)
    case PhysicalOp.Slot.Row => Set(0, 1)
    case PhysicalOp.Slot.TripleKey | PhysicalOp.Slot.TripleLeftValue |
        PhysicalOp.Slot.TripleRightValue | PhysicalOp.Slot.TripleRow =>
      Set(0, 1, 2)

  private def fullWidth(op: PhysicalOp): Set[Int] = op.kind match
    case PhysicalOp.Kind.Triples | PhysicalOp.Kind.LongTriples | PhysicalOp.Kind.StringTriples |
        PhysicalOp.Kind.LongOuter | PhysicalOp.Kind.StringOuter | PhysicalOp.Kind.CountSums |
        PhysicalOp.Kind.LongCountSums | PhysicalOp.Kind.StringCountSums |
        PhysicalOp.Kind.IntLongTriples | PhysicalOp.Kind.IntLongOuter =>
      Set(0, 1, 2)
    case PhysicalOp.Kind.Ints | PhysicalOp.Kind.Longs | PhysicalOp.Kind.Floats |
        PhysicalOp.Kind.Float32s | PhysicalOp.Kind.Pairs | PhysicalOp.Kind.LongPairs |
        PhysicalOp.Kind.LongCounts | PhysicalOp.Kind.StringPairs | PhysicalOp.Kind.Strings |
        PhysicalOp.Kind.Bools | PhysicalOp.Kind.GroupedInts | PhysicalOp.Kind.GroupedStrings |
        PhysicalOp.Kind.GroupedLongs | PhysicalOp.Kind.IntLongSums |
        PhysicalOp.Kind.GroupedIntLongs | PhysicalOp.Kind.Columns =>
      Set(0, 1)

  private def planChild(plan: Plan[_]): Option[Plan[_]] = plan match
    case Plan.KeysOp(source) => Some(source)
    case Plan.ValuesOp(source) => Some(source)
    case Plan.FilterOp(source, _) => Some(source)
    case Plan.FilterKeysOp(source, _) => Some(source)
    case Plan.FilterValuesOp(source, _) => Some(source)
    case Plan.MapOp(source, _) => Some(source)
    case Plan.MapValuesOp(source, _) => Some(source)
    case Plan.MapIntKeyOp(source, _) => Some(source)
    case Plan.FlatMapOp(source, _) => Some(source)
    case Plan.FlatMapValuesOp(source, _) => Some(source)
    case Plan.MapPartitionsOp(source, _) => Some(source)
    case Plan.DistinctOp(source) => Some(source)
    case Plan.RepartitionOp(source, _) => Some(source)
    case Plan.CoalesceOp(source, _) => Some(source)
    case Plan.PartitionByOp(source, _) => Some(source)
    case Plan.GroupByKeyOp(source) => Some(source)
    case Plan.CountByKeyOp(source) => Some(source)
    case Plan.CountSumByKeyOp(source) => Some(source)
    case Plan.CountSumByLongKeyOp(source) => Some(source)
    case Plan.CountSumByStringKeyOp(source) => Some(source)
    case Plan.CountSumByIntLongKeyOp(source) => Some(source)
    case Plan.ExtremumByKeyOp(source, _) => Some(source)
    case Plan.WideFilterOp(source, _, _) => Some(source)
    case Plan.WideProjectOp(source, _) => Some(source)
    case Plan.WideComputeOp(source, _, _) => Some(source)
    case Plan.WideGroupOp(source, _, _) => Some(source)
    case Plan.WideSortOp(source, _) => Some(source)
    case Plan.WideLimitOp(source, _, _) => Some(source)
    case Plan.WindowOp(source, _, _, _, _) => Some(source)
    case Plan.ReduceByKeyOp(source, _) => Some(source)
    case Plan.SortByOp(source, _, _) => Some(source)
    case Plan.SortByIntKeyOp(source) => Some(source)
    case Plan.SortByIntValueDescOp(source) => Some(source)
    case Plan.SortByLongKeyOp(source) => Some(source)
    case Plan.SortByStringKeyOp(source) => Some(source)
    case Plan.SortByLongValueDescOp(source) => Some(source)
    case Plan.SortByStringValueDescOp(source) => Some(source)
    case Plan.SortByIntLongKeyOp(source) => Some(source)
    case Plan.SortByIntLongValueDescOp(source) => Some(source)
    case Plan.Source(_, _) | Plan.UnionOp(_, _) | Plan.IntersectOp(_, _, _) |
        Plan.ExceptOp(_, _, _) | Plan.JoinOp(_, _, _) | Plan.LeftOuterJoinOp(_, _, _) |
        Plan.RightOuterJoinOp(_, _, _) | Plan.FullOuterJoinOp(_, _, _) | Plan.CoGroupOp(_, _) |
        Plan.WideJoinOp(_, _, _, _, _) | Plan.WideLeftJoinOp(_, _, _, _, _) | Plan.RelOp(_, _) =>
      None

  private def joinSides(
      plan: Plan[_],
      op: PhysicalOp,
  ): Option[(Plan[_], PhysicalOp, Plan[_], PhysicalOp)] =
    def pair(left: Plan[_], right: Plan[_], leftOp: PhysicalOp, rightOp: PhysicalOp) =
      Some((left, leftOp, right, rightOp))

    (plan, op) match
      case (Plan.JoinOp(left, right, _), PhysicalOp.HashJoin(leftOp, rightOp)) =>
        pair(left, right, leftOp, rightOp)
      case (Plan.JoinOp(left, right, _), PhysicalOp.LongHashJoin(leftOp, rightOp)) =>
        pair(left, right, leftOp, rightOp)
      case (Plan.JoinOp(left, right, _), PhysicalOp.IntLongHashJoin(leftOp, rightOp)) =>
        pair(left, right, leftOp, rightOp)
      case (
            Plan.LeftOuterJoinOp(left, right, _),
            PhysicalOp.IntLongHashLeftOuter(leftOp, rightOp),
          ) =>
        pair(left, right, leftOp, rightOp)
      case (
            Plan.RightOuterJoinOp(left, right, _),
            PhysicalOp.IntLongHashRightOuter(leftOp, rightOp),
          ) =>
        pair(left, right, leftOp, rightOp)
      case (
            Plan.FullOuterJoinOp(left, right, _),
            PhysicalOp.IntLongHashFullOuter(leftOp, rightOp),
          ) =>
        pair(left, right, leftOp, rightOp)
      case (Plan.JoinOp(left, right, _), PhysicalOp.IntLongBroadcastJoin(leftOp, rightOp, _)) =>
        pair(left, right, leftOp, rightOp)
      case (
            Plan.LeftOuterJoinOp(left, right, _),
            PhysicalOp.IntLongBroadcastLeftOuter(leftOp, rightOp),
          ) =>
        pair(left, right, leftOp, rightOp)
      case (
            Plan.RightOuterJoinOp(left, right, _),
            PhysicalOp.IntLongBroadcastRightOuter(leftOp, rightOp),
          ) =>
        pair(left, right, leftOp, rightOp)
      case (
            Plan.FullOuterJoinOp(left, right, _),
            PhysicalOp.IntLongBroadcastFullOuter(leftOp, rightOp),
          ) =>
        pair(left, right, leftOp, rightOp)
      case (Plan.JoinOp(left, right, _), PhysicalOp.IntLongSortMergeJoin(leftOp, rightOp)) =>
        pair(left, right, leftOp, rightOp)
      case (
            Plan.LeftOuterJoinOp(left, right, _),
            PhysicalOp.IntLongSortMergeLeftOuter(leftOp, rightOp),
          ) =>
        pair(left, right, leftOp, rightOp)
      case (
            Plan.RightOuterJoinOp(left, right, _),
            PhysicalOp.IntLongSortMergeRightOuter(leftOp, rightOp),
          ) =>
        pair(left, right, leftOp, rightOp)
      case (
            Plan.FullOuterJoinOp(left, right, _),
            PhysicalOp.IntLongSortMergeFullOuter(leftOp, rightOp),
          ) =>
        pair(left, right, leftOp, rightOp)
      case (Plan.JoinOp(left, right, _), PhysicalOp.LongSortMergeJoin(leftOp, rightOp)) =>
        pair(left, right, leftOp, rightOp)
      case (Plan.JoinOp(left, right, _), PhysicalOp.StringHashJoin(leftOp, rightOp)) =>
        pair(left, right, leftOp, rightOp)
      case (Plan.JoinOp(left, right, _), PhysicalOp.StringSortMergeJoin(leftOp, rightOp)) =>
        pair(left, right, leftOp, rightOp)
      case (Plan.JoinOp(left, right, _), PhysicalOp.SortMergeJoin(leftOp, rightOp)) =>
        pair(left, right, leftOp, rightOp)
      case (Plan.JoinOp(left, right, _), PhysicalOp.BroadcastJoin(leftOp, rightOp, _)) =>
        pair(left, right, leftOp, rightOp)
      case (Plan.JoinOp(left, right, _), PhysicalOp.LongBroadcastJoin(leftOp, rightOp, _)) =>
        pair(left, right, leftOp, rightOp)
      case (Plan.JoinOp(left, right, _), PhysicalOp.StringBroadcastJoin(leftOp, rightOp, _)) =>
        pair(left, right, leftOp, rightOp)
      case (Plan.LeftOuterJoinOp(left, right, _), PhysicalOp.HashLeftOuter(leftOp, rightOp)) =>
        pair(left, right, leftOp, rightOp)
      case (
            Plan.LeftOuterJoinOp(left, right, _),
            PhysicalOp.BroadcastLeftOuter(leftOp, rightOp),
          ) =>
        pair(left, right, leftOp, rightOp)
      case (
            Plan.LeftOuterJoinOp(left, right, _),
            PhysicalOp.SortMergeLeftOuter(leftOp, rightOp),
          ) =>
        pair(left, right, leftOp, rightOp)
      case (Plan.RightOuterJoinOp(left, right, _), PhysicalOp.HashRightOuter(leftOp, rightOp)) =>
        pair(left, right, leftOp, rightOp)
      case (
            Plan.RightOuterJoinOp(left, right, _),
            PhysicalOp.BroadcastRightOuter(leftOp, rightOp),
          ) =>
        pair(left, right, leftOp, rightOp)
      case (
            Plan.RightOuterJoinOp(left, right, _),
            PhysicalOp.SortMergeRightOuter(leftOp, rightOp),
          ) =>
        pair(left, right, leftOp, rightOp)
      case (Plan.FullOuterJoinOp(left, right, _), PhysicalOp.HashFullOuter(leftOp, rightOp)) =>
        pair(left, right, leftOp, rightOp)
      case (
            Plan.FullOuterJoinOp(left, right, _),
            PhysicalOp.BroadcastFullOuter(leftOp, rightOp),
          ) =>
        pair(left, right, leftOp, rightOp)
      case (
            Plan.FullOuterJoinOp(left, right, _),
            PhysicalOp.SortMergeFullOuter(leftOp, rightOp),
          ) =>
        pair(left, right, leftOp, rightOp)
      case (
            Plan.LeftOuterJoinOp(left, right, _),
            PhysicalOp.LongHashLeftOuter(leftOp, rightOp),
          ) =>
        pair(left, right, leftOp, rightOp)
      case (
            Plan.LeftOuterJoinOp(left, right, _),
            PhysicalOp.LongBroadcastLeftOuter(leftOp, rightOp),
          ) =>
        pair(left, right, leftOp, rightOp)
      case (
            Plan.LeftOuterJoinOp(left, right, _),
            PhysicalOp.LongSortMergeLeftOuter(leftOp, rightOp),
          ) =>
        pair(left, right, leftOp, rightOp)
      case (
            Plan.RightOuterJoinOp(left, right, _),
            PhysicalOp.LongHashRightOuter(leftOp, rightOp),
          ) =>
        pair(left, right, leftOp, rightOp)
      case (
            Plan.RightOuterJoinOp(left, right, _),
            PhysicalOp.LongBroadcastRightOuter(leftOp, rightOp),
          ) =>
        pair(left, right, leftOp, rightOp)
      case (
            Plan.RightOuterJoinOp(left, right, _),
            PhysicalOp.LongSortMergeRightOuter(leftOp, rightOp),
          ) =>
        pair(left, right, leftOp, rightOp)
      case (
            Plan.FullOuterJoinOp(left, right, _),
            PhysicalOp.LongHashFullOuter(leftOp, rightOp),
          ) =>
        pair(left, right, leftOp, rightOp)
      case (
            Plan.FullOuterJoinOp(left, right, _),
            PhysicalOp.LongBroadcastFullOuter(leftOp, rightOp),
          ) =>
        pair(left, right, leftOp, rightOp)
      case (
            Plan.FullOuterJoinOp(left, right, _),
            PhysicalOp.LongSortMergeFullOuter(leftOp, rightOp),
          ) =>
        pair(left, right, leftOp, rightOp)
      case (
            Plan.LeftOuterJoinOp(left, right, _),
            PhysicalOp.StringHashLeftOuter(leftOp, rightOp),
          ) =>
        pair(left, right, leftOp, rightOp)
      case (
            Plan.LeftOuterJoinOp(left, right, _),
            PhysicalOp.StringBroadcastLeftOuter(leftOp, rightOp),
          ) =>
        pair(left, right, leftOp, rightOp)
      case (
            Plan.LeftOuterJoinOp(left, right, _),
            PhysicalOp.StringSortMergeLeftOuter(leftOp, rightOp),
          ) =>
        pair(left, right, leftOp, rightOp)
      case (
            Plan.RightOuterJoinOp(left, right, _),
            PhysicalOp.StringHashRightOuter(leftOp, rightOp),
          ) =>
        pair(left, right, leftOp, rightOp)
      case (
            Plan.RightOuterJoinOp(left, right, _),
            PhysicalOp.StringBroadcastRightOuter(leftOp, rightOp),
          ) =>
        pair(left, right, leftOp, rightOp)
      case (
            Plan.RightOuterJoinOp(left, right, _),
            PhysicalOp.StringSortMergeRightOuter(leftOp, rightOp),
          ) =>
        pair(left, right, leftOp, rightOp)
      case (
            Plan.FullOuterJoinOp(left, right, _),
            PhysicalOp.StringHashFullOuter(leftOp, rightOp),
          ) =>
        pair(left, right, leftOp, rightOp)
      case (
            Plan.FullOuterJoinOp(left, right, _),
            PhysicalOp.StringBroadcastFullOuter(leftOp, rightOp),
          ) =>
        pair(left, right, leftOp, rightOp)
      case (
            Plan.FullOuterJoinOp(left, right, _),
            PhysicalOp.StringSortMergeFullOuter(leftOp, rightOp),
          ) =>
        pair(left, right, leftOp, rightOp)
      case _ => None
