package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.{AggKind, ColumnPick, Plan, Rel}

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
  @SuppressWarnings(Array("org.wartremover.warts.Throw", "org.wartremover.warts.Equals"))
  def ordinals(plan: Plan[_], op: PhysicalOp): Set[Int] =
    // B7e-4a commit 1 only: the op walk must equal the plan walk on every plan the suite runs.
    val byPlan = walk(plan, op, fullWidth(op))
    val byOp = ordinals(op)
    if byPlan != byOp then
      val message = s"ColumnUse drift on ${op.shape}: plan $byPlan, op $byOp"
      System.err.println(message)
      throw new AssertionError(message)
    byPlan

  /** Ordinals to encode at the scan, read from the physical tree alone. */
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
    case PhysicalOp.Project(child) => demand(child, parent union consumedOrdinals(child.kind))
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
    case PhysicalOp.TypedJoin(left, right, _, _) =>
      demand(left, Set(0, 1)) union demand(right, Set(0, 1))
    case PhysicalOp.JoinProbeSum(left, right, _) =>
      demand(left, Set(0, 1)) union demand(right, Set(0, 1))
    case _ => fullWidth(op)

  private def walk(plan: Plan[_], op: PhysicalOp, parent: Set[Int]): Set[Int] =
    walkAt(plan, op, parent)

  private def walkAt(
      plan: Plan[_],
      op: PhysicalOp,
      parent: Set[Int],
  ): Set[Int] = (plan, op) match
    case (Plan.Source(_, _), _: PhysicalOp.Scan) => parent
    case (
          Plan.RelOp(Rel.Project(_, _, Some(ColumnPick.Key)), Vector(source)),
          PhysicalOp.Column(child, 0),
        ) =>
      walk(source, child, Set(0))
    case (
          Plan.RelOp(Rel.Project(_, _, Some(ColumnPick.Value)), Vector(source)),
          PhysicalOp.Column(child, 1),
        ) =>
      walk(source, child, Set(1))
    case (_, PhysicalOp.Column(child, ordinal)) =>
      planChild(plan).fold(fullWidth(op))(source => walk(source, child, Set(ordinal)))
    case (Plan.FilterKeysOp(source, _), PhysicalOp.Filter(child, PhysicalOp.Slot.Key, _)) =>
      walk(source, child, parent union Set(0))
    case (Plan.FilterValuesOp(source, _), PhysicalOp.Filter(child, PhysicalOp.Slot.Value, _)) =>
      walk(source, child, parent union Set(1))
    case (Plan.FilterOp(source, _), PhysicalOp.Filter(child, slot, _)) =>
      walk(source, child, parent union slotDemand(slot))
    case (Plan.MapValuesOp(source, _), PhysicalOp.MapValue(child, _)) =>
      walk(source, child, parent union Set(0, 1))
    case (Plan.MapValuesOp(source, _), PhysicalOp.IntLongMapValue(child, _)) =>
      walk(source, child, parent union Set(0, 1))
    case (Plan.MapIntKeyOp(source, _), PhysicalOp.MapKey(child, _)) =>
      // The key is always read. A values-only parent still has to encode column 0.
      walk(source, child, parent union Set(0))
    case (Plan.MapOp(source, _), PhysicalOp.Project(child)) =>
      // The mapper sees the whole input record. An element project reads no pair ordinal.
      walk(source, child, parent union consumedOrdinals(child.kind))
    case (
          Plan.RelOp(Rel.Union(_, _, Some(_)), Vector(left, right)),
          PhysicalOp.Union(leftOp, rightOp),
        ) =>
      walk(left, leftOp, parent) union walk(right, rightOp, parent)
    case (
          Plan.RelOp(Rel.Distinct(_, Some(_)), Vector(source)),
          PhysicalOp.Dedupe(child),
        ) =>
      walk(source, child, parent)
    case (
          Plan.RelOp(Rel.Distinct(_, Some(_)), Vector(source)),
          PhysicalOp.WideDistinct(child),
        ) =>
      walk(source, child, parent)
    case (
          Plan.RelOp(
            Rel.Intersect(_, _, _, Some(_)) | Rel.Except(_, _, _, Some(_)),
            Vector(left, right),
          ),
          // Both set ops walk both sides; the physical kind does not change ordinal demand.
          PhysicalOp.WideSetOp(leftOp, rightOp, _, _),
        ) =>
      walk(left, leftOp, parent) union walk(right, rightOp, parent)
    case (logical, PhysicalOp.Pipeline(child, steps)) =>
      walk(
        ColumnarPlanner.below(logical, steps.size),
        child,
        parent union consumedOrdinals(child.kind),
      )
    case (plan, PhysicalOp.Exchange(child)) =>
      walk(plan, child, parent union Set(0, 1))
    case (
          Plan.RelOp(
            Rel.Aggregate(_, _, _, Some(AggKind.ReduceByKey(_))),
            Vector(Plan.MapOp(AsJoin(left, right, _), _)),
          ),
          PhysicalOp.JoinProbeSum(leftOp, rightOp, _),
        ) =>
      walk(left, leftOp, Set(0, 1)) union walk(right, rightOp, Set(0, 1))
    case (
          Plan.RelOp(Rel.Aggregate(_, _, _, Some(AggKind.GroupByKey)), Vector(source)),
          PhysicalOp.Agg(PhysicalOp.Exchange(child), AggForm.CountByKey, _),
        ) =>
      // Keys of the group read the key column only. Skip the exchange's pair demand so a bare
      // scan does not encode values. A value filter below still unions ordinal 1.
      walk(source, child, parent union Set(0))
    case (
          Plan.RelOp(Rel.Aggregate(_, _, _, Some(_)), Vector(source)),
          PhysicalOp.Agg(child, _, _),
        ) =>
      walk(source, child, parent union Set(0, 1))
    case (
          Plan.RelOp(Rel.Sort(_, _, Some(_)), Vector(source)),
          PhysicalOp.Sort(child, _),
        ) =>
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
    case Plan.RelOp(Rel.Project(_, _, Some(_)), Vector(source)) => Some(source)
    case Plan.FilterOp(source, _) => Some(source)
    case Plan.FilterKeysOp(source, _) => Some(source)
    case Plan.FilterValuesOp(source, _) => Some(source)
    case Plan.MapOp(source, _) => Some(source)
    case Plan.MapValuesOp(source, _) => Some(source)
    case Plan.MapIntKeyOp(source, _) => Some(source)
    case Plan.FlatMapOp(source, _) => Some(source)
    case Plan.FlatMapValuesOp(source, _) => Some(source)
    case Plan.MapPartitionsOp(source, _) => Some(source)
    case Plan.RelOp(Rel.Distinct(_, Some(_)), Vector(source)) => Some(source)
    case Plan.RelOp(Rel.Aggregate(_, _, _, Some(_)), Vector(source)) => Some(source)
    case Plan.RepartitionOp(source, _) => Some(source)
    case Plan.CoalesceOp(source, _) => Some(source)
    case Plan.PartitionByOp(source, _) => Some(source)
    case Plan.RelOp(Rel.Window(Rel.ElemScan(_), _, _, _, _), Vector(source)) => Some(source)
    case Plan.SortByOp(source, _, _) => Some(source)
    case Plan.RelOp(Rel.Sort(_, _, Some(_)), Vector(source)) => Some(source)
    case Plan.Source(_, _) | Plan.CoGroupOp(_, _) | Plan.RelOp(_, _) =>
      None

  /**
   * Both inputs of a join. The plan place and the physical place have to agree. A broadcast build
   * side is not a child, so [[PhysicalOp.children]] is the left side then the right side.
   */
  private def joinSides(
      plan: Plan[_],
      op: PhysicalOp,
  ): Option[(Plan[_], PhysicalOp, Plan[_], PhysicalOp)] =
    (planPlace(plan), joinPlace(op), op.children) match
      case (Some((place, left, right)), Some(found), leftOp :: rightOp :: Nil) if place == found =>
        Some((left, leftOp, right, rightOp))
      case _ => None

  private enum Place:
    case Inner, Left, Right, Full

  private def planPlace(plan: Plan[_]): Option[(Place, Plan[_], Plan[_])] = plan match
    case AsJoin(left, right, _) => Some((Place.Inner, left, right))
    case AsLeftJoin(left, right, _) => Some((Place.Left, left, right))
    case AsRightJoin(left, right, _) => Some((Place.Right, left, right))
    case AsFullJoin(left, right, _) => Some((Place.Full, left, right))
    case _ => None

  private def joinPlace(op: PhysicalOp): Option[Place] = op match
    case PhysicalOp.TypedJoin(_, _, choice, _) =>
      JoinNode.place(choice) match
        case JoinClass.Place.Inner => Some(Place.Inner)
        case JoinClass.Place.Left => Some(Place.Left)
        case JoinClass.Place.Right => Some(Place.Right)
        case JoinClass.Place.Full => Some(Place.Full)
    case _ => None
