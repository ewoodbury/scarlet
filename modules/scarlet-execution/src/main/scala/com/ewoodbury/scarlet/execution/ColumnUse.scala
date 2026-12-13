package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.AggKind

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

  /**
   * Ordinals to encode at the scan, read from the physical tree. `0` is the key, `1` the value,
   * `2` the right join value.
   */
  def ordinals(op: PhysicalOp): Set[Int] = demand(op, fullWidth(op))

  private def demand(op: PhysicalOp, parent: Set[Int]): Set[Int] = op match
    case _: PhysicalOp.Scan => parent
    case PhysicalOp.Column(child, ordinal) => demand(child, Set(ordinal))
    case PhysicalOp.Filter(child, slot, _) => demand(child, parent union slotDemand(slot))
    case PhysicalOp.MapValue(child, _) => demand(child, parent union Set(0, 1))
    case PhysicalOp.IntLongMapValue(child, _) => demand(child, parent union Set(0, 1))
    // The key is always read. A values-only parent still has to encode column 0.
    case PhysicalOp.MapKey(child, _) => demand(child, parent union Set(0))
    // The mapper sees the whole input record. An element project reads no pair ordinal.
    case PhysicalOp.Project(child, _) => demand(child, parent union consumedOrdinals(child.kind))
    case PhysicalOp.Pipeline(child, _) => demand(child, parent union consumedOrdinals(child.kind))
    case PhysicalOp.Union(left, right) => demand(left, parent) union demand(right, parent)
    // Both set ops walk both sides; the physical kind does not change ordinal demand.
    case PhysicalOp.WideSetOp(left, right, _, _) =>
      demand(left, parent) union demand(right, parent)
    case PhysicalOp.Dedupe(child) => demand(child, parent)
    case PhysicalOp.WideDistinct(child) => demand(child, parent)
    case PhysicalOp.Exchange(child) => demand(child, parent union Set(0, 1))
    // Keys of a group read the key column only. Skip the exchange's pair demand so a bare scan
    // does not encode values. A value filter below still unions ordinal 1.
    case PhysicalOp.Agg(PhysicalOp.Exchange(child), AggForm.CountByKey, AggKind.GroupByKey) =>
      demand(child, parent union Set(0))
    case PhysicalOp.Agg(child, _, _) => demand(child, parent union Set(0, 1))
    case PhysicalOp.Sort(child, _) => demand(child, parent union Set(0, 1))
    // A join reads both columns of each pair input. A triple slot above the join does not replace
    // that demand with the slot's ordinal. A broadcast build side is not a child.
    case PhysicalOp.TypedJoin(left, right, _, _, _) =>
      demand(left, Set(0, 1)) union demand(right, Set(0, 1))
    case PhysicalOp.JoinProbeSum(left, right, _) =>
      demand(left, Set(0, 1)) union demand(right, Set(0, 1))
    case _ => fullWidth(op)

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
