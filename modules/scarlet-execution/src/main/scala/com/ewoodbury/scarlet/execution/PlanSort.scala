package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.{Plan, SortKey, SortKind, WindowCall, WindowFrame}
import com.ewoodbury.scarlet.execution.PlanInfo.{Operator, ReducerWitness}
import com.ewoodbury.scarlet.execution.schema.*

/**
 * The sort, set, and window planner: one entry point for the typed key sorts and their partition
 * info, typed union, distinct, intersect and except, and window lowering. Each node asks
 * [[PlanInfo]] for its kernel here, as the separate lowerings it replaces did, and the trace names
 * keep those objects' names. The families follow in order: sort, union, distinct, set operations,
 * window.
 *
 * ===Sort===
 * Lowers a typed key sort and reports its layout.
 *
 * [[SortKind.IntKey]] lowers when its child is a scan of int pairs, filters over that scan, one
 * int-pair [[PhysicalOp.Project]] on that scan or filter stack, one key or value filter
 * immediately above that project, one [[PhysicalOp.MapKey]] on that scan or filter stack, or one
 * key or value filter immediately above that map, to [[SortForm.SortByIntKey]]. Neither function
 * is read. A null input key stays null, is not passed to the key function or a key predicate, and
 * orders as zero. [[pairMapKeyOnScan]] names that map. [[slotAboveMapKey]] names that filter.
 * [[FilterChain.selected]] returns `None` for it, and [[com.ewoodbury.scarlet.columnar.RankSplit]]
 * sorts the published pairs. [[SortKind.IntValueDesc]] lowers for a scan, filters over that scan,
 * one int-pair [[PhysicalOp.Project]] on that scan or filter stack, one key or value filter
 * immediately above that project, one [[PhysicalOp.MapKey]] on that scan or filter stack, one key
 * or value filter immediately above that map, or one int [[PhysicalOp.MapValue]] on that scan or
 * filter stack, to [[SortForm.SortByIntValueDesc]]. [[pairProjectOnScan]] names that project.
 * [[intSlotAboveProject]] names the slot above it. [[pairMapKeyOnScan]] names the key map.
 * [[slotAboveMapKey]] names that filter. [[pairMapValueOnScan]] names the value map. Neither
 * function is read. [[com.ewoodbury.scarlet.columnar.IntTopN]] orders the published pairs, value
 * descending then key ascending. One key or value filter immediately above that project keeps the
 * index when it names the projected rows, and [[IntTopN]] orders those rows. A null input key
 * stays null, is not passed to the key function, and orders as zero. A null value stays null, is
 * not passed to `mapValues`, and orders as zero. [[SortKind.LongKey]] lowers for a scan of long
 * pairs, filters over that scan, one long-pair [[PhysicalOp.Project]] on that scan or filter
 * stack, or one key or value filter immediately above that project, to [[SortForm.SortByLongKey]].
 * [[LongPairSlot.oneProject]] names that project. Neither function is read. A bare project
 * publishes both columns and [[com.ewoodbury.scarlet.columnar.RankSplitLong]] sorts those batches.
 * One key or value filter above that project sorts the survivor index of the projected batches.
 * The slot is not applied to the scan under the project.
 * [[com.ewoodbury.scarlet.columnar.RankSplitLong]] sorts that index and does not call `visitKeys`.
 * [[SortKind.StringKey]] lowers for a scan of string pairs, filters over that scan, one
 * string-pair [[PhysicalOp.Project]] on that scan or filter stack, or one key or value filter
 * immediately above that project, to [[SortForm.SortByStringKey]]. Neither function is read. The
 * sort reads the published batches through [[com.ewoodbury.scarlet.columnar.StringRankSplit]] and
 * does not call `visitKeys`. A second map, a second slot, a whole-row filter above the int
 * project, a second slot or a whole-row filter above the long project, and a second slot or a
 * whole-row filter above the string project stay on the row path. `mapValues` under an int, long,
 * or string key sort stays on the row path. A second map, a slot above that `mapValues`, a second
 * slot, a whole-row filter, and a project under the value-sort key map stay on the row path. A
 * second slot, a whole-row filter, and a second map above [[PhysicalOp.MapKey]] under a key sort
 * stay on the row path. [[PhysicalOp.MapKey]] under a long key sort stays on the row path.
 * [[PhysicalOp.MapValue]] under a long or string key sort stays on the row path. Any other map,
 * aggregate, or join under a sort stays on the row path. A filter above a second project, a map,
 * or a join does not lower. [[acceptsAsChild]] refuses every sort, so a join, aggregate, or
 * projection above a sort stays on the row path. One row filter above an int, long, or string key
 * sort is admitted only for a fully present key column. A slot filter, including a long-pair row
 * filter and a whole-row string filter, sorts the survivor index. Over the budget, with spill on,
 * that index is spilled. A long sort spills through the same budget as an int sort. The physical
 * op stays [[SortForm.SortByLongKey]]. A string sort spills through that same budget. The physical
 * op stays [[SortForm.SortByStringKey]].
 *
 * The sorts share one ordering tag: range distribution on the row key, ascending by effective key.
 * A null int or long key orders as zero and stays null. A null string key orders as `""` and stays
 * null. The caller supplies the columnar layout. Int pairs and long pairs use the same layout
 * today. String pairs use [[Layout.StringPair]].
 *
 * Each lower asks [[PlanInfo]] on the child layout before it builds the sort. [[scala.None]] from
 * the binder is [[scala.None]] from lower. A layout the sort already accepts still builds the same
 * [[PhysicalOp]] class. The shape checks stay: a second map, a second slot, and a whole-row filter
 * are not a different layout, and they stay on the row path.
 * [[com.ewoodbury.scarlet.execution.schema.PlanInfo.tag]] is not this decision.
 * ===Union===
 * Lowering and partition info for a typed Rel.Union.
 *
 * A union concatenates two inputs that report the same [[Output.Columns]] layout. It keeps no
 * partitioner: the output is an unknown-width concatenation of both sides, in an unsorted columnar
 * layout. [[PlanInfo.choose]] is asked on each child before that comparison.
 * [[com.ewoodbury.scarlet.execution.schema.PlanInfo.tag]] is not this decision.
 *
 * The kind check stays. [[PhysicalOp.Union.kind]] is the left child, and [[KindTable.schemaOf]]
 * reads that kind. [[PhysicalOp.JoinProbeSum]] is [[KindTable.ProbeSum]], not
 * [[KindTable.AssumedIntLong]], so a probe sum and a triple project do not share a layout. Two
 * probe sums still do. Binding them would publish [[PhysicalOp.Kind.IntLongSums]]. The union
 * interpreter does not run that node, and the failure is not a
 * [[com.ewoodbury.scarlet.columnar.ColumnarFallback]], so the row path would not run. A grouped
 * batch is not a column batch. Those shapes stay on the row path.
 * ===Distinct===
 * Lowers `distinct` of an int, long, double, float, or string column.
 *
 * The child is an exchange, and the kernel performs the shuffle. [[PhysicalOp.Kind.Ints]],
 * [[PhysicalOp.Kind.Longs]], [[PhysicalOp.Kind.Floats]], [[PhysicalOp.Kind.Float32s]], and
 * [[PhysicalOp.Kind.Strings]] lower to [[PhysicalOp.Dedupe]]. Every other kind stays on the row
 * path.
 *
 * [[apply]] asks [[PlanInfo]] before it builds. [[scala.None]] from the binder stays
 * [[scala.None]]. The kind check stays, so a column type the binder does not tag is not the only
 * refusal. [[com.ewoodbury.scarlet.execution.schema.PlanInfo.tag]] is not this decision.
 * ===Set operations===
 * Lowering for a typed Rel.Intersect and a typed Rel.Except.
 *
 * A wide column tree with a known schema lowers to [[PhysicalOp.WideSetOp]]. Any other kind stays
 * on the row path.
 * ===Window===
 * Lowering for [[com.ewoodbury.scarlet.core.Rel.Window]].
 *
 * A wide column tree with a known schema lowers to [[PhysicalOp.WideWindow]]. Any other kind stays
 * on the row path. The trace name stays `WindowOp`.
 */
private[execution] object PlanSort:

  /** A parent cannot wrap a sort. The sort itself is lowered by [[ColumnarPlanner.lower]]. */
  def acceptsAsChild(op: PhysicalOp): Boolean = op match
    case PhysicalOp.Sort(_, SortForm.SortByIntKey) |
        PhysicalOp.Sort(_, SortForm.SortByIntValueDesc) |
        PhysicalOp.Sort(_, SortForm.SortByLongKey) | PhysicalOp.Sort(_, SortForm.SortByStringKey) |
        PhysicalOp.Sort(_, SortForm.SortByLongValueDesc) |
        PhysicalOp.Sort(_, SortForm.SortByStringValueDesc) |
        PhysicalOp.Sort(_, SortForm.SortByIntLongKey) |
        PhysicalOp.Sort(_, SortForm.SortByIntLongValueDesc) =>
      false
    case _ => true

  /**
   * The eight typed sorts. `kind` names the pair type of `source`. Wide SQL does not call this.
   */
  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  def lowerKind(
      kind: SortKind,
      source: Plan[?],
      lowerPlan: Plan[_] => Option[PhysicalOp],
  ): Option[PhysicalOp] = kind match
    case SortKind.IntKey =>
      lowerInt(source.asInstanceOf[Plan[(Int, Int)]], lowerPlan)
    case SortKind.IntValueDesc =>
      lowerIntValueDesc(source.asInstanceOf[Plan[(Int, Int)]], lowerPlan)
    case SortKind.LongKey =>
      lowerLong(source.asInstanceOf[Plan[(Long, Long)]], lowerPlan)
    case SortKind.LongValueDesc =>
      lowerLongValue(source.asInstanceOf[Plan[(Long, Long)]], lowerPlan)
    case SortKind.StringKey =>
      lowerString(source.asInstanceOf[Plan[(String, Int)]], lowerPlan)
    case SortKind.StringValueDesc =>
      lowerStringValue(source.asInstanceOf[Plan[(String, Int)]], lowerPlan)
    case SortKind.IntLongKey =>
      lowerIntLongKey(source.asInstanceOf[Plan[(Int, Long)]], lowerPlan)
    case SortKind.IntLongValueDesc =>
      lowerIntLongValue(source.asInstanceOf[Plan[(Int, Long)]], lowerPlan)

  def lowerInt(
      source: Plan[(Int, Int)],
      lowerPlan: Plan[_] => Option[PhysicalOp],
  ): Option[PhysicalOp] =
    lowerKeyed(
      lowerPlan(source),
      Operator.SortByIntKey,
      "SortByIntKeyOp",
      acceptsIntKeyChild,
      child => PhysicalOp.Sort(child, SortForm.SortByIntKey),
    )

  def lowerIntValueDesc(
      source: Plan[(Int, Int)],
      lowerPlan: Plan[_] => Option[PhysicalOp],
  ): Option[PhysicalOp] =
    lowerKeyed(
      lowerPlan(source),
      Operator.SortByIntValueDesc,
      "SortByIntValueDescOp",
      acceptsValueDescChild,
      child => PhysicalOp.Sort(child, SortForm.SortByIntValueDesc),
    )

  def lowerLong(
      source: Plan[(Long, Long)],
      lowerPlan: Plan[_] => Option[PhysicalOp],
  ): Option[PhysicalOp] =
    lowerKeyed(
      lowerPlan(source),
      Operator.SortByLongKey,
      "SortByLongKeyOp",
      acceptsLongKeyChild,
      child => PhysicalOp.Sort(child, SortForm.SortByLongKey),
    )

  def lowerString(
      source: Plan[(String, Int)],
      lowerPlan: Plan[_] => Option[PhysicalOp],
  ): Option[PhysicalOp] =
    lowerKeyed(
      lowerPlan(source),
      Operator.SortByStringKey,
      "SortByStringKeyOp",
      acceptsStringKeyChild,
      child => PhysicalOp.Sort(child, SortForm.SortByStringKey),
    )

  def lowerLongValue(
      source: Plan[(Long, Long)],
      lowerPlan: Plan[_] => Option[PhysicalOp],
  ): Option[PhysicalOp] =
    lowerKeyed(
      lowerPlan(source),
      Operator.SortByLongValueDesc,
      "SortByLongValueDescOp",
      acceptsLongValueChild,
      child => PhysicalOp.Sort(child, SortForm.SortByLongValueDesc),
    )

  def lowerStringValue(
      source: Plan[(String, Int)],
      lowerPlan: Plan[_] => Option[PhysicalOp],
  ): Option[PhysicalOp] =
    lowerKeyed(
      lowerPlan(source),
      Operator.SortByStringValueDesc,
      "SortByStringValueDescOp",
      acceptsStringValueChild,
      child => PhysicalOp.Sort(child, SortForm.SortByStringValueDesc),
    )

  /**
   * Bare widening, or filters of it. A second map stays on the row path. `choose` is not called.
   */
  def lowerIntLongKey(
      source: Plan[(Int, Long)],
      lowerPlan: Plan[_] => Option[PhysicalOp],
  ): Option[PhysicalOp] =
    lowerWidened(
      lowerPlan(source),
      "SortByIntLongKeyOp",
      intLongKeyChild,
      child => PhysicalOp.Sort(child, SortForm.SortByIntLongKey),
    )

  /** The key-sort child, or one `Long => Long` map of it. A filter above that map stays empty. */
  def lowerIntLongValue(
      source: Plan[(Int, Long)],
      lowerPlan: Plan[_] => Option[PhysicalOp],
  ): Option[PhysicalOp] =
    lowerWidened(
      lowerPlan(source),
      "SortByIntLongValueDescOp",
      intLongValueChild,
      child => PhysicalOp.Sort(child, SortForm.SortByIntLongValueDesc),
    )

  /** Shape check only. [[Output.IntLongPairs]] is not fed to [[PlanInfo.choose]]. */
  private def lowerWidened(
      lowered: Option[PhysicalOp],
      node: String,
      accepts: PhysicalOp => Boolean,
      build: PhysicalOp => PhysicalOp,
  ): Option[PhysicalOp] =
    lowered match
      case Some(child) if accepts(child) => Some(build(child))
      case Some(child) =>
        LoweringTrace.note(node, child.kind, "SortLowering")
        None
      case None =>
        LoweringTrace.noteIfEmpty(node, "SortLowering")
        None

  /**
   * [[PhysicalOp.IntLongMapValue]], or a filter stack on it. A map of that widening is refused.
   */
  private def intLongKeyChild(op: PhysicalOp): Boolean = op match
    case _: PhysicalOp.IntLongMapValue => true
    case PhysicalOp.Filter(child, _, _) => intLongKeyChild(child)
    case _ => false

  /** [[intLongKeyChild]], or one [[PhysicalOp.MapValue]] of that child. */
  private def intLongValueChild(op: PhysicalOp): Boolean = op match
    case PhysicalOp.MapValue(child, _) => intLongKeyChild(child)
    case other => intLongKeyChild(other)

  /**
   * Ask [[PlanInfo]] before building. [[scala.None]] from the binder stays [[scala.None]]. A tag
   * the sort accepts still has to pass the shape check, which refuses a second map, a second slot,
   * and a whole-row filter. Those shapes share a layout with a scan the sort already runs.
   */
  private def lowerKeyed(
      lowered: Option[PhysicalOp],
      operator: Operator,
      node: String,
      accepts: PhysicalOp => Boolean,
      build: PhysicalOp => PhysicalOp,
  ): Option[PhysicalOp] =
    lowered match
      case Some(child) if tagged(child, operator) && accepts(child) =>
        Some(build(child))
      case Some(child) =>
        LoweringTrace.note(node, child.kind, "SortLowering")
        None
      case None =>
        LoweringTrace.noteIfEmpty(node, "SortLowering")
        None

  /** Binder tag for `child`, or false when the layout is one this sort refuses. */
  private def tagged(child: PhysicalOp, operator: Operator): Boolean =
    asked(child, operator) match
      case Some(tag) => sameSort(operator, tag)
      case None => false

  /**
   * [[PlanInfo.choose]] on the child columns. An opaque child is [[scala.None]] and does not call
   * [[PlanInfo.choose]]. The reducer witness is not a sort input.
   */
  private def asked(child: PhysicalOp, operator: Operator): Option[KernelChoice] =
    val bound = PlanInfo.Bound.of(child, Vector.empty, ReducerWitness.NotApplicable)
    bound.output match
      case Output.Columns(columns) =>
        PlanInfo.choose(
          columns,
          operator,
          ReducerWitness.NotApplicable,
          PlanInfo.Bound.nulls(bound),
          PlanInfo.Bound.side(bound),
        )
      case Output.IntLongPairs(_) | Output.Opaque(_) => None

  /** True when `tag` is the sort `operator` names. Any other tag is a refusal. */
  private def sameSort(operator: Operator, tag: KernelChoice): Boolean =
    (operator, tag) match
      case (Operator.SortByIntKey, KernelChoice.SortByIntKey) => true
      case (Operator.SortByIntValueDesc, KernelChoice.SortByIntValueDesc) => true
      case (Operator.SortByLongKey, KernelChoice.SortByLongKey) => true
      case (Operator.SortByStringKey, KernelChoice.SortByStringKey) => true
      case (Operator.SortByLongValueDesc, KernelChoice.SortByLongValueDesc) => true
      case (Operator.SortByStringValueDesc, KernelChoice.SortByStringValueDesc) => true
      case _ => false

  /**
   * A scan of int pairs, filters over that scan, one pair [[PhysicalOp.Project]] on that scan or
   * filter stack, one key or value filter immediately above that project, one
   * [[PhysicalOp.MapKey]] on that scan or filter stack, or one key or value filter immediately
   * above that map. [[pairMapKeyOnScan]] names the map. [[slotAboveMapKey]] names that filter.
   * Neither function is read. A second project is not a scan or a filter. A second slot, a
   * whole-row filter, a second map, and `mapValues` are not this shape. A long or string project
   * has another kind.
   */
  private def acceptsIntKeyChild(op: PhysicalOp): Boolean =
    acceptsScanOrFilters(op, PhysicalOp.Kind.Pairs) || pairProjectOnScan(op) ||
      intSlotAboveProject(op) || pairMapKeyOnScan(op) || slotAboveMapKey(op)

  /**
   * A scan of int pairs, filters over that scan, one int-pair project on that scan or filter
   * stack, one key or value filter immediately above that project, one [[PhysicalOp.MapKey]] on
   * that scan or filter stack, one key or value filter immediately above that map, or one int
   * [[PhysicalOp.MapValue]] on that scan or filter stack. [[pairProjectOnScan]] names the project.
   * [[intSlotAboveProject]] names the slot above it. [[pairMapKeyOnScan]] names the key map.
   * [[slotAboveMapKey]] names the filter. [[pairMapValueOnScan]] names the value map. Neither
   * function is read. A second slot, a whole-row filter, a second project, a second map, a slot
   * above the value map, and a project under the map are not this shape.
   */
  private def acceptsValueDescChild(op: PhysicalOp): Boolean =
    acceptsScanOrFilters(op, PhysicalOp.Kind.Pairs) || pairProjectOnScan(op) ||
      intSlotAboveProject(op) || pairMapKeyOnScan(op) || slotAboveMapKey(op) ||
      pairMapValueOnScan(op)

  /**
   * One int-pair project whose child is a scan or an int-pair filter stack. The function is not
   * read. [[FilterChain.selected]] returns `None` for this shape so a value sort does not index
   * the scan under the project.
   */
  private[execution] def pairProjectOnScan(op: PhysicalOp): Boolean = op match
    case PhysicalOp.Project(child, _)
        if (op.kind eq PhysicalOp.Kind.Pairs) &&
          acceptsScanOrFilters(child, PhysicalOp.Kind.Pairs) =>
      true
    case _ => false

  /**
   * One [[PhysicalOp.MapKey]] whose child is a scan or an int-pair filter stack. The function is
   * not read. [[FilterChain.selected]] returns `None` because [[MapIntKey.inTree]], so a key sort
   * and a value sort do not index the scan under the map.
   * [[com.ewoodbury.scarlet.columnar.RankSplit]] orders the published pairs for the key sort. A
   * second map and a project under the map are not this shape. One key or value filter above the
   * map is [[slotAboveMapKey]], and that slot is a key-sort child.
   */
  private[execution] def pairMapKeyOnScan(op: PhysicalOp): Boolean = op match
    case PhysicalOp.MapKey(child, _) if acceptsScanOrFilters(child, PhysicalOp.Kind.Pairs) =>
      true
    case _ => false

  /**
   * One int [[PhysicalOp.MapValue]] whose child is a scan or an int-pair filter stack. The
   * function is not read. [[FilterChain.selected]] returns `None` for this shape so a value sort
   * does not index the scan under the map. A slot above the map is not this shape.
   */
  private[execution] def pairMapValueOnScan(op: PhysicalOp): Boolean = op match
    case PhysicalOp.MapValue(child, _)
        if (op.kind eq PhysicalOp.Kind.Pairs) &&
          acceptsScanOrFilters(child, PhysicalOp.Kind.Pairs) =>
      true
    case _ => false

  /**
   * One key or value slot whose child is [[pairMapKeyOnScan]]. The predicate is not read. A
   * whole-row slot, a second slot, and a filter above anything else are not this shape.
   */
  private[execution] def slotAboveMapKey(op: PhysicalOp): Boolean = op match
    case PhysicalOp.Filter(child, PhysicalOp.Slot.Key | PhysicalOp.Slot.Value, _) =>
      pairMapKeyOnScan(child)
    case _ => false

  /**
   * One key or value slot whose child is [[pairProjectOnScan]]. The predicate is not read. A
   * whole-row slot, a second slot, and a filter above anything else are not this shape. A key sort
   * and a value sort both admit this slot. The value sort keeps the index when it names the
   * projected rows.
   */
  private def intSlotAboveProject(op: PhysicalOp): Boolean = op match
    case PhysicalOp.Filter(child, PhysicalOp.Slot.Key | PhysicalOp.Slot.Value, _) =>
      pairProjectOnScan(child)
    case _ => false

  /**
   * A scan of long pairs, filters over that scan, one long-pair project on that scan or filter
   * stack, or one key or value filter immediately above that project. [[LongPairSlot.oneProject]]
   * names the project. Neither function is read. A second project is not a scan or a filter.
   * `mapValues` is not a project. A second slot, a whole-row filter above the project, and
   * [[PhysicalOp.MapKey]] are not this shape.
   */
  private def acceptsLongKeyChild(op: PhysicalOp): Boolean =
    acceptsScanOrFilters(op, PhysicalOp.Kind.LongPairs) || LongPairSlot.oneProject(op) ||
      longSlotAboveProject(op)

  /**
   * A scan of long pairs, filters over that scan, one long-pair project, one key or value filter
   * above that project, or one long [[PhysicalOp.MapValue]] on that scan or filter stack. A slot
   * above the value map, a second map, and a whole-row filter above the project are not this
   * shape.
   */
  private def acceptsLongValueChild(op: PhysicalOp): Boolean =
    acceptsScanOrFilters(op, PhysicalOp.Kind.LongPairs) || LongPairSlot.oneProject(op) ||
      longSlotAboveProject(op) || longMapValueOnScan(op)

  /** One long [[PhysicalOp.MapValue]] on a scan or a long-pair filter stack. */
  private def longMapValueOnScan(op: PhysicalOp): Boolean = op match
    case PhysicalOp.MapValue(child, _)
        if (op.kind eq PhysicalOp.Kind.LongPairs) &&
          acceptsScanOrFilters(child, PhysicalOp.Kind.LongPairs) =>
      true
    case _ => false

  /**
   * One key or value slot whose child is [[LongPairSlot.oneProject]]. The predicate is not read.
   */
  private def longSlotAboveProject(op: PhysicalOp): Boolean = op match
    case PhysicalOp.Filter(child, PhysicalOp.Slot.Key | PhysicalOp.Slot.Value, _) =>
      LongPairSlot.oneProject(child)
    case _ => false

  /**
   * A scan of string pairs, filters over that scan, one string-pair project on that scan or filter
   * stack, or one key or value filter immediately above that project. Neither function is read. A
   * second project is not a scan or a filter. `mapValues` is not a project. A second slot, a
   * whole-row filter above the project, and a filter above anything else are not this shape.
   */
  private def acceptsStringKeyChild(op: PhysicalOp): Boolean =
    acceptsScanOrFilters(op, PhysicalOp.Kind.StringPairs) || StringPairSlot.oneProject(op) ||
      slotFilterAboveProject(op)

  /**
   * A scan of string pairs, filters over that scan, one string-pair project, one key or value
   * filter above that project, or one string [[PhysicalOp.MapValue]] on that scan or filter stack.
   * A slot above the value map, a second map, and a whole-row filter above the project are not
   * this shape.
   */
  private def acceptsStringValueChild(op: PhysicalOp): Boolean =
    acceptsScanOrFilters(op, PhysicalOp.Kind.StringPairs) || StringPairSlot.oneProject(op) ||
      slotFilterAboveProject(op) || stringMapValueOnScan(op)

  /** One string [[PhysicalOp.MapValue]] on a scan or a string-pair filter stack. */
  private def stringMapValueOnScan(op: PhysicalOp): Boolean = op match
    case PhysicalOp.MapValue(child, _)
        if (op.kind eq PhysicalOp.Kind.StringPairs) &&
          acceptsScanOrFilters(child, PhysicalOp.Kind.StringPairs) =>
      true
    case _ => false

  /**
   * One key or value slot whose child is [[StringPairSlot.oneProject]]. The predicate is not read.
   */
  private def slotFilterAboveProject(op: PhysicalOp): Boolean = op match
    case PhysicalOp.Filter(child, PhysicalOp.Slot.Key | PhysicalOp.Slot.Value, _) =>
      StringPairSlot.oneProject(child)
    case _ => false

  /**
   * A scan of `kind`, or filters over that scan. A map, aggregate, or join is not a sort child.
   * [[acceptsIntKeyChild]], [[acceptsLongKeyChild]], and [[acceptsStringKeyChild]] are the sorts
   * that also admit one pair project.
   */
  private def acceptsScanOrFilters(op: PhysicalOp, kind: PhysicalOp.Kind): Boolean = op match
    case PhysicalOp.Scan(scanned, _) if scanned eq kind => true
    case PhysicalOp.Filter(child, _, _) => acceptsScanOrFilters(child, kind)
    case _ => false

  def info(shuffleWidth: Int, layout: Layout): PartitioningInfo =
    PartitioningInfo(
      Distribution.Range(shuffleWidth, PartitioningInfo.RowKeyOrdinals),
      OrderingTag.Sorted(PartitioningInfo.RowKeyOrdinals, Seq(true)),
      layout,
    )

  /** Range width is the shuffle width. Order is value descending, then key ascending. */
  def infoValueDesc(shuffleWidth: Int, layout: Layout): PartitioningInfo =
    PartitioningInfo(
      Distribution.Range(shuffleWidth, Seq(1, 0)),
      OrderingTag.Sorted(Seq(1, 0), Seq(false, true)),
      layout,
    )

  def lower(
      left: Plan[_],
      right: Plan[_],
      lowerChild: Plan[_] => Option[PhysicalOp],
  ): Option[PhysicalOp] =
    (lowerChild(left), lowerChild(right)) match
      case (Some(leftOp), Some(rightOp)) if binds(leftOp, rightOp) =>
        Some(PhysicalOp.Union(leftOp, rightOp))
      case (Some(leftOp), Some(rightOp)) =>
        LoweringTrace.note("UnionOp", leftOp.kind, rightOp.kind, "UnionLowering")
        None
      case _ =>
        LoweringTrace.noteIfEmpty("UnionOp", "UnionLowering")
        None

  /**
   * Same column layout, and a kind [[ColumnsConcat]] can append.
   *
   * [[agreed]] asks the binder even when the kinds differ, so a mixed pair is not refused before
   * [[PlanInfo.choose]].
   */
  private def binds(left: PhysicalOp, right: PhysicalOp): Boolean =
    wideColumns(left, right) || (agreed(left, right) && executable(left, right))

  /**
   * Two wide column trees with the same schema. The typed union binder does not tag
   * [[PhysicalOp.Kind.Columns]], and [[concatenable]] still refuses that kind.
   */
  private def wideColumns(left: PhysicalOp, right: PhysicalOp): Boolean =
    (left.kind, right.kind) match
      case (PhysicalOp.Kind.Columns, PhysicalOp.Kind.Columns) =>
        (WideLowering.fieldsOf(left), WideLowering.fieldsOf(right)) match
          case (Some(leftFields), Some(rightFields)) =>
            com.ewoodbury.scarlet.core.Schema.same(leftFields, rightFields)
          case _ => false
      case _ => false

  /**
   * Both children are [[Output.Columns]], the tags are [[KernelChoice.Union]], and the columns
   * match.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Equals"))
  private def agreed(left: PhysicalOp, right: PhysicalOp): Boolean =
    (columnsOf(left), columnsOf(right)) match
      case (Some(leftColumns), Some(rightColumns)) =>
        tagged(left, leftColumns) && tagged(right, rightColumns) && leftColumns == rightColumns
      case _ =>
        false

  /**
   * [[PlanInfo.choose]] on `columns`. An opaque child does not reach this call. The reducer
   * witness is not a union input.
   */
  private def tagged(op: PhysicalOp, columns: Vector[ColumnLayout]): Boolean =
    val bound = PlanInfo.Bound.of(op, Vector.empty, ReducerWitness.NotApplicable)
    PlanInfo.choose(
      columns,
      Operator.Union,
      ReducerWitness.NotApplicable,
      PlanInfo.Bound.nulls(bound),
      PlanInfo.Bound.side(bound),
    ) match
      case Some(KernelChoice.Union) => true
      case _ => false

  private def columnsOf(op: PhysicalOp): Option[Vector[ColumnLayout]] = KindTable.known(op) match
    case Output.Columns(columns) => Some(columns)
    case Output.IntLongPairs(_) | Output.Opaque(_) => None

  /**
   * Same kind, and a batch [[ColumnsConcat]] can append.
   *
   * Grouped kinds are not column batches. [[PhysicalOp.Kind.IntLongSums]] is only
   * [[PhysicalOp.JoinProbeSum]], which the union interpreter does not run.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Equals"))
  private def executable(left: PhysicalOp, right: PhysicalOp): Boolean =
    left.kind == right.kind && concatenable(left.kind)

  private def concatenable(kind: PhysicalOp.Kind): Boolean = kind match
    case PhysicalOp.Kind.GroupedInts | PhysicalOp.Kind.GroupedStrings |
        PhysicalOp.Kind.GroupedLongs | PhysicalOp.Kind.IntLongSums |
        PhysicalOp.Kind.GroupedIntLongs | PhysicalOp.Kind.IntLongTriples |
        PhysicalOp.Kind.IntLongOuter | PhysicalOp.Kind.Columns =>
      false
    case PhysicalOp.Kind.Ints | PhysicalOp.Kind.Longs | PhysicalOp.Kind.Floats |
        PhysicalOp.Kind.Float32s | PhysicalOp.Kind.Bools | PhysicalOp.Kind.Strings |
        PhysicalOp.Kind.Pairs | PhysicalOp.Kind.LongPairs | PhysicalOp.Kind.StringPairs |
        PhysicalOp.Kind.Triples | PhysicalOp.Kind.LongTriples | PhysicalOp.Kind.StringTriples |
        PhysicalOp.Kind.LongCounts | PhysicalOp.Kind.LongOuter | PhysicalOp.Kind.StringOuter |
        PhysicalOp.Kind.CountSums | PhysicalOp.Kind.LongCountSums |
        PhysicalOp.Kind.StringCountSums =>
      true

  def info(
      op: PhysicalOp.Union,
      infoOf: PhysicalOp => PartitioningInfo,
      layout: Layout,
  ): PartitioningInfo =
    PartitioningInfo(
      Distribution.Unknown(infoOf(op.left).numPartitions + infoOf(op.right).numPartitions),
      OrderingTag.Unsorted,
      layout,
    )

  def apply(child: PhysicalOp): Option[PhysicalOp] =
    if wideColumns(child) then Some(PhysicalOp.WideDistinct(child))
    else if tagged(child) && acceptedKind(child) then
      Some(PhysicalOp.Dedupe(PhysicalOp.Exchange(child)))
    else
      LoweringTrace.note("DistinctOp", child.kind, "DistinctLowering")
      None

  /**
   * A wide column tree with a known schema. The typed distinct binder does not tag
   * [[PhysicalOp.Kind.Columns]].
   */

  /** Binder tag for this distinct, or false when the layout is one distinct refuses. */
  private def tagged(child: PhysicalOp): Boolean =
    PlanInfo.asked(child, Operator.Distinct) match
      case Some(KernelChoice.Dedupe) => true
      case _ => false

  /** An int, long, double, or string column. A pair or a bool is not this shape. */
  private def acceptedKind(child: PhysicalOp): Boolean = child.kind match
    case PhysicalOp.Kind.Ints | PhysicalOp.Kind.Longs | PhysicalOp.Kind.Floats |
        PhysicalOp.Kind.Strings | PhysicalOp.Kind.Float32s =>
      true
    case PhysicalOp.Kind.Pairs | PhysicalOp.Kind.Triples | PhysicalOp.Kind.Bools |
        PhysicalOp.Kind.LongPairs | PhysicalOp.Kind.LongCounts | PhysicalOp.Kind.LongTriples |
        PhysicalOp.Kind.StringPairs | PhysicalOp.Kind.StringTriples | PhysicalOp.Kind.GroupedInts |
        PhysicalOp.Kind.GroupedStrings | PhysicalOp.Kind.GroupedLongs | PhysicalOp.Kind.LongOuter |
        PhysicalOp.Kind.StringOuter | PhysicalOp.Kind.CountSums | PhysicalOp.Kind.LongCountSums |
        PhysicalOp.Kind.StringCountSums | PhysicalOp.Kind.IntLongSums |
        PhysicalOp.Kind.GroupedIntLongs | PhysicalOp.Kind.IntLongTriples |
        PhysicalOp.Kind.IntLongOuter | PhysicalOp.Kind.Columns =>
      false

  def intersect(left: PhysicalOp, right: PhysicalOp, all: Boolean): Option[PhysicalOp] =
    lower(left, right, intersect = true, all)

  def except(left: PhysicalOp, right: PhysicalOp, all: Boolean): Option[PhysicalOp] =
    lower(left, right, intersect = false, all)

  private def lower(
      left: PhysicalOp,
      right: PhysicalOp,
      intersect: Boolean,
      all: Boolean,
  ): Option[PhysicalOp] =
    if wideColumns(left) && wideColumns(right) then
      Some(PhysicalOp.WideSetOp(left, right, all, intersect))
    else
      val name = if intersect then "IntersectOp" else "ExceptOp"
      LoweringTrace.note(name, left.kind, right.kind, "SetOpLowering")
      None

  private def wideColumns(op: PhysicalOp): Boolean = op.kind match
    case PhysicalOp.Kind.Columns => WideLowering.fieldsOf(op).isDefined
    case _ => false

  def apply(
      child: PhysicalOp,
      partitions: Vector[Int],
      keys: Vector[SortKey],
      calls: Vector[WindowCall],
      frame: WindowFrame,
  ): Option[PhysicalOp] =
    if wideColumns(child) && calls.nonEmpty then
      Some(PhysicalOp.WideWindow(child, partitions, keys, calls, frame))
    else
      LoweringTrace.note("WindowOp", child.kind, "WindowLowering")
      None

  // Binder table rows for this family, asked through [[PlanInfo.choose]].
  /**
   * Typed sorts on a pair and `distinct` of one column. First match over disjoint
   * `(types, operator)` pairs; any other pair is [[scala.None]].
   */
  private[execution] def pairSort(
      types: Vector[ColumnType],
      operator: Operator,
  ): Option[KernelChoice] =
    (types, operator) match
      case (Vector(ColumnType.Int32, ColumnType.Int32), Operator.SortByIntKey) =>
        Some(KernelChoice.SortByIntKey)
      case (Vector(ColumnType.Int32, ColumnType.Int32), Operator.SortByIntValueDesc) =>
        Some(KernelChoice.SortByIntValueDesc)
      case (Vector(ColumnType.Int64, ColumnType.Int64), Operator.SortByLongKey) =>
        Some(KernelChoice.SortByLongKey)
      case (Vector(ColumnType.Int64, ColumnType.Int64), Operator.SortByLongValueDesc) =>
        Some(KernelChoice.SortByLongValueDesc)
      case (Vector(ColumnType.Utf8Dict, ColumnType.Int32), Operator.SortByStringKey) =>
        Some(KernelChoice.SortByStringKey)
      case (Vector(ColumnType.Utf8Dict, ColumnType.Int32), Operator.SortByStringValueDesc) =>
        Some(KernelChoice.SortByStringValueDesc)
      case (Vector(ColumnType.Int32), Operator.Distinct) =>
        Some(KernelChoice.Dedupe)
      case (Vector(ColumnType.Int64), Operator.Distinct) =>
        Some(KernelChoice.Dedupe)
      case (Vector(ColumnType.Float64), Operator.Distinct) =>
        Some(KernelChoice.Dedupe)
      case (Vector(ColumnType.Float32), Operator.Distinct) =>
        Some(KernelChoice.Dedupe)
      case (Vector(ColumnType.Utf8Dict), Operator.Distinct) =>
        Some(KernelChoice.Dedupe)
      case _ =>
        None
