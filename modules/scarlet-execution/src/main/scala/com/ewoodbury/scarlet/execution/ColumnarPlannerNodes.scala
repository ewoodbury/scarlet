package com.ewoodbury.scarlet.execution

import scala.annotation.tailrec

import com.ewoodbury.scarlet.api.DictionaryStringPredicate
import com.ewoodbury.scarlet.columnar.*
import com.ewoodbury.scarlet.core.{AggKind, ColumnPick, Plan, Rel, ScarletConf}

import ColumnarPlanner.ElementStep

/**
 * Node cases for [[ColumnarPlanner]].
 *
 * `lowerPlan` stays on the planner. These cases call it for a child, and it calls them for a node.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Any",
    "org.wartremover.warts.AsInstanceOf",
    "org.wartremover.warts.Throw",
    "org.wartremover.warts.Null",
  ),
)
private[execution] trait ColumnarPlannerNodes:
  protected def lowerPlan(plan: Plan[_]): Option[PhysicalOp]

  /**
   * Lower `plan` when a parent can wrap it. [[SortLowering.acceptsAsChild]] refuses a sort, so
   * this does not wrap one. [[filterOverKeySort]] is the exception for one filter over an int,
   * long, or string key sort, and only when that key column is fully present. A join, aggregate,
   * or projection above a sort stays on the row path.
   */
  protected def lowerChild(plan: Plan[_]): Option[PhysicalOp] =
    lowerPlan(plan).filter(SortLowering.acceptsAsChild)

  protected def lowerPlanNode(plan: Plan[_]): Option[PhysicalOp] = plan match
    case Plan.RelOp(Rel.Union(_, _, Some(_)), Vector(left, right)) =>
      // A key map can still hold a null key. Union would publish it, and the pair decoder
      // rejects a clear bit. That shape stays on the row path.
      UnionLowering.lower(left, right, lowerChild).filterNot(MapIntKey.inTree)
    case Plan.RelOp(Rel.Distinct(_, Some(_)), Vector(source)) =>
      lowerChild(source).flatMap(DistinctLowering.apply)
    case Plan.RelOp(Rel.Intersect(_, _, all, Some(_)), Vector(left, right)) =>
      (lowerChild(left), lowerChild(right)) match
        case (Some(leftOp), Some(rightOp)) => SetOpLowering.intersect(leftOp, rightOp, all)
        case _ => None
    case Plan.RelOp(Rel.Except(_, _, all, Some(_)), Vector(left, right)) =>
      (lowerChild(left), lowerChild(right)) match
        case (Some(leftOp), Some(rightOp)) => SetOpLowering.except(leftOp, rightOp, all)
        case _ => None
    case plan if JoinLowering.isJoin(plan) => JoinLowering.lower(plan, lowerChild)
    case Plan.RelOp(Rel.Sort(_, _, Some(kind)), Vector(source)) =>
      SortLowering.lowerKind(kind, source, lowerPlan)
    case Plan.RelOp(Rel.Aggregate(_, _, _, Some(kind)), Vector(source)) =>
      kind match
        case AggKind.GroupByKey =>
          lowerChild(source).flatMap(AggLower.group)
        case AggKind.CountByKey =>
          AggregateBinding.count(source, lowerChild)
        case AggKind.ReduceByKey(fn) =>
          JoinProbeAggregate
            .lower(source, fn, lowerChild)
            .orElse(AggregateBinding.reduce(source, fn, lowerChild))
        case AggKind.CountSumInt | AggKind.CountSumLong | AggKind.CountSumString |
            AggKind.CountSumIntLong =>
          AggregateBinding.countSum(source, kind, lowerChild)
        case AggKind.Extremum(minimum) =>
          AggregateBinding.extremum(source, minimum, lowerChild)
    case Plan.RelOp(Rel.Project(_, _, Some(ColumnPick.Key)), Vector(grouped)) =>
      grouped match
        case Plan.RelOp(Rel.Aggregate(_, _, _, Some(AggKind.GroupByKey)), Vector(source)) =>
          KeyValueLowering.groupKeys(source, lowerChild)
        case source =>
          KeyValueLowering.project(source, 0, lowerChild)
    case Plan.RelOp(Rel.Project(_, _, Some(ColumnPick.Value)), Vector(source)) =>
      KeyValueLowering.project(source, 1, lowerChild)
    case Plan.RelOp(rel, sources) if sources.nonEmpty =>
      val (op, rest) = RelStage.physical(rel, sources)
      if rest.nonEmpty then None else op
    case _: Plan.RelOp[?] => None
    case source: Plan.Source[_] =>
      ScanLowering.classify(source).map(kind => PhysicalOp.Scan(kind, source.partitions))
    case Plan.FilterKeysOp(source, predicate) =>
      columnFilter(source, PhysicalOp.Slot.Key, predicate)
    case Plan.FilterValuesOp(source, predicate) =>
      columnFilter(source, PhysicalOp.Slot.Value, predicate)
    case Plan.MapValuesOp(source, mapper) =>
      if (returnsUnboxedInt(mapper)) then mapValue(source, PhysicalOp.Kind.Pairs, mapper)
      else if (returnsUnboxedLong(mapper)) then mapValue(source, PhysicalOp.Kind.LongPairs, mapper)
      else if (FunctionWitness.declaredIntToLong(mapper)) then intLongMapValue(source, mapper)
      else None
    case Plan.MapIntKeyOp(source, fn) =>
      lowerChild(source).flatMap { child =>
        // A second key map above a slot filter would publish the filtered key. Two maps with
        // no filter between them still lower. An int-to-long value is not an int pair.
        if (MapIntKey.filtered(child) || intLongMapped(child)) then None
        else
          child.kind match
            case PhysicalOp.Kind.Pairs => Some(PhysicalOp.MapKey(child, fn))
            case _ => None
      }
    case _ => None

  private[execution] def elementSteps(
      plan: Plan[_],
      limit: Int,
  ): (Plan[_], List[ElementStep]) =
    @tailrec
    def collect(
        current: Plan[_],
        remaining: Int,
        steps: List[ElementStep],
    ): (Plan[_], List[ElementStep]) =
      if (remaining == 0) then (current, steps)
      else
        current match
          case Plan.FilterOp(source, predicate) =>
            collect(source, remaining - 1, ElementStep.Filter(predicate) :: steps)
          case Plan.MapOp(source, mapper) =>
            collect(source, remaining - 1, ElementStep.Project(mapper) :: steps)
          case _ => (current, steps)

    collect(plan, limit, Nil)

  /**
   * The plan under the outer `count` element steps of `plan`.
   *
   * A rel chain is one node, not `count` map and filter nodes. The steps live on the physical
   * pipeline, and the source the chain was built over is the scan those steps read.
   */
  private[execution] def below(plan: Plan[_], count: Int): Plan[_] = plan match
    case Plan.RelOp(_, sources) if count > 0 =>
      sources.headOption.getOrElse(elementSteps(plan, count)._1)
    case other => elementSteps(other, count)._1

  /**
   * One [[PhysicalOp.Pipeline]] per element chain, for a caller that carries the steps in a
   * [[com.ewoodbury.scarlet.core.Rel]] instead of a plan.
   *
   * A rel chain states one node per step, so appending cannot nest: a step over an existing
   * pipeline joins it, exactly as [[lowerElementSteps]] folds a stack of plan steps into one op. A
   * pair chain keeps the plan path. Bools, float32, and the element kinds go to
   * [[lowerElementSteps]], which keeps one filter as [[PhysicalOp.Filter]].
   */
  private[execution] def elementChain(
      child: PhysicalOp,
      steps: List[ElementStep],
  ): Option[PhysicalOp] = child match
    case PhysicalOp.Pipeline(base, existing) => Some(PhysicalOp.Pipeline(base, existing ++ steps))
    case _ =>
      child.kind match
        case PhysicalOp.Kind.Ints | PhysicalOp.Kind.Longs | PhysicalOp.Kind.Floats |
            PhysicalOp.Kind.Float32s | PhysicalOp.Kind.Strings | PhysicalOp.Kind.Bools =>
          lowerElementSteps(child, steps)
        case _ => None

  protected def lowerElementSteps(
      child: PhysicalOp,
      steps: List[ElementStep],
  ): Option[PhysicalOp] = child.kind match
    case PhysicalOp.Kind.Bools =>
      if (FilterBinding.element(child, steps)) then BoolPipeline.lower(child, steps) else None
    case PhysicalOp.Kind.Ints | PhysicalOp.Kind.Longs | PhysicalOp.Kind.Floats |
        PhysicalOp.Kind.Strings =>
      // The kind names this element chain. [[ProjectBinding]] asks for [[KernelChoice.Project]]
      // or [[KernelChoice.Pipeline]]. This match does not pick the class.
      ProjectBinding.chain(child, steps)
    case PhysicalOp.Kind.Float32s =>
      float32Steps(child, steps)
    case PhysicalOp.Kind.Pairs | PhysicalOp.Kind.Triples | PhysicalOp.Kind.LongPairs =>
      steps.foldLeft(Option(child)) { (current, step) =>
        current.flatMap(op => lowerElementStep(op, step))
      }
    case PhysicalOp.Kind.StringPairs =>
      steps.foldLeft(Option(child)) { (current, step) =>
        current.flatMap(op => lowerStringRow(op, step))
      }
    case PhysicalOp.Kind.LongCounts | PhysicalOp.Kind.LongTriples | PhysicalOp.Kind.StringTriples |
        PhysicalOp.Kind.GroupedInts | PhysicalOp.Kind.GroupedStrings |
        PhysicalOp.Kind.GroupedLongs | PhysicalOp.Kind.LongOuter | PhysicalOp.Kind.StringOuter |
        PhysicalOp.Kind.CountSums | PhysicalOp.Kind.LongCountSums |
        PhysicalOp.Kind.StringCountSums | PhysicalOp.Kind.IntLongSums |
        PhysicalOp.Kind.GroupedIntLongs | PhysicalOp.Kind.IntLongTriples |
        PhysicalOp.Kind.IntLongOuter | PhysicalOp.Kind.Columns =>
      None

  /**
   * A whole-row string filter, or one `(String, Int) => (String, Int)` project. A whole-row filter
   * above a string-pair project stays on the row path. A project above a slot filter on that
   * project stays there too. [[SortLowering.lowerString]] admits one such project under the sort.
   */
  protected def lowerStringRow(child: PhysicalOp, step: ElementStep): Option[PhysicalOp] =
    step match
      case ElementStep.Filter(_) if StringPairSlot.containsProject(child) => None
      case ElementStep.Filter(predicate) =>
        FilterBinding.fixed(child, PhysicalOp.Slot.Row, predicate)
      case ElementStep.Project(mapper)
          if returnsIntPair(mapper) && !StringPairSlot.filterCoversProject(child) =>
        Some(PhysicalOp.Project(child, mapper))
      case ElementStep.Project(_) => None

  protected def lowerElementStep(child: PhysicalOp, step: ElementStep): Option[PhysicalOp] =
    // A whole-row filter or a project above a key map sees a null key the row path unboxes.
    if (MapIntKey.inTree(child)) then None
    else
      step match
        // A whole-row filter above a long-pair project stays on the row path. A filter over a
        // scan, or over a long-pair filter stack that has no project, still lowers.
        case ElementStep.Filter(_) if LongPairSlot.containsProject(child) => None
        case ElementStep.Filter(predicate) =>
          FilterBinding.row(child, predicate)
        case ElementStep.Project(_) if intLongMapped(child) => None
        case ElementStep.Project(mapper) =>
          child.kind match
            case PhysicalOp.Kind.Triples if child.isInnerTriple =>
              Some(PhysicalOp.Project(child, mapper))
            case PhysicalOp.Kind.Pairs if returnsIntPair(mapper) =>
              Some(PhysicalOp.Project(child, mapper))
            case PhysicalOp.Kind.LongPairs if returnsIntPair(mapper) =>
              Some(PhysicalOp.Project(child, mapper))
            case _ => None

  protected val MaxDictionaryStringLiterals = 8

  private[execution] def dictionaryStringLiterals(predicate: Any): Option[Vector[String]] =
    predicate match
      case recognized: DictionaryStringPredicate[?] =>
        val literals = recognized.literals
        Option.when(
          literals.nonEmpty &&
            literals.length <= MaxDictionaryStringLiterals &&
            literals.forall(presentLiteral),
        )(literals)
      case _ => None

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  protected def presentLiteral(value: String): Boolean = value match
    case null => false
    case _ => true

  /**
   * Int value to long value. The kind check runs before the ask, so a string pair and a long pair
   * leave [[ColumnBinding.chooseCallsForTest]] at zero. [[MapIntKey.inTree]] refuses first.
   */
  protected def intLongMapValue(source: Plan[_], fn: AnyRef): Option[PhysicalOp] =
    lowerChild(source).flatMap { child =>
      if (MapIntKey.inTree(child)) then None
      else
        child.kind match
          case PhysicalOp.Kind.Pairs => IntLongMapBinding.value(child, fn)
          case _ => None
    }

  /**
   * The widened map, or a filter or long `mapValues` on it. A parent that matches
   * [[PhysicalOp.Kind.Pairs]] must not build an int-pair project or a key map on it.
   */
  protected def intLongMapped(op: PhysicalOp): Boolean =
    IntLongParents.widened(op)

  protected def mapValue(source: Plan[_], kind: PhysicalOp.Kind, fn: AnyRef): Option[PhysicalOp] =
    lowerChild(source).flatMap { child =>
      // mapValues keeps a null key. The pair decoder of that parent rejects the clear bit.
      if (MapIntKey.inTree(child)) then None
      else
        // The kind agrees the value column with the witness. [[MapValueBinding]] asks.
        // This match does not build the class.
        (child.kind, kind) match
          case (PhysicalOp.Kind.Pairs | PhysicalOp.Kind.StringPairs, PhysicalOp.Kind.Pairs) =>
            MapValueBinding.value(child, fn)
          case (PhysicalOp.Kind.LongPairs, PhysicalOp.Kind.LongPairs) =>
            MapValueBinding.value(child, fn)
          // [[ColumnBinding.asked]] stays [[scala.None]] for this layout, so the long map is not
          // a binder tag. The value column is already `Int64`.
          case (_, PhysicalOp.Kind.LongPairs) if IntLongParents.widened(child) =>
            Some(PhysicalOp.MapValue(child, fn))
          case _ => None
    }

  /** Unboxed `Int => Int` via [[FunctionWitness]], same as an int element project. */
  protected def returnsUnboxedInt(function: Any): Boolean =
    FunctionWitness.declaredElement(PhysicalOp.Kind.Ints, function)

  /**
   * `Tuple2 => Tuple2` via [[FunctionWitness]], the same witness shape as [[returnsUnboxedInt]].
   * Erasure does not separate `(Int, Int)` from `(Long, Long)` or `(Long, Int)`. The child kind
   * selects the cell. The int-pair kernel declines a cell that is not an int. The long-pair kernel
   * declines a cell that is not a long. The string-pair kernel declines a cell that is not a
   * string or an int. This does not call `function` and does not read its body.
   * [[FunctionWitness.declaredElement]] stays false for [[PhysicalOp.Kind.LongPairs]] and
   * [[PhysicalOp.Kind.StringPairs]].
   */
  protected def returnsIntPair(function: Any): Boolean =
    FunctionWitness.declaredElement(PhysicalOp.Kind.Pairs, function)

  /** Unboxed `Long => Long` via [[FunctionWitness]], same as a long element project. */
  protected def returnsUnboxedLong(function: Any): Boolean =
    FunctionWitness.declaredElement(PhysicalOp.Kind.Longs, function)

  protected def columnFilter(
      source: Plan[_],
      slot: PhysicalOp.Slot,
      predicate: AnyRef,
  ): Option[PhysicalOp] =
    lowerChild(source).flatMap { child =>
      // One key or value slot above one int key map, one string-pair project, or one long-pair
      // project. The predicate is not read. Every other child asks [[FilterBinding]]. One slot
      // above an int-long project stays there. A second slot, and an unprojected join, stay empty.
      if (
          MapIntKey.slotAbove(child, slot) || StringPairSlot.oneProject(child) ||
          LongPairSlot.oneProject(child)
        )
      then Some(PhysicalOp.Filter(child, slot, predicate))
      else if (
          MapIntKey.inTree(child) || LongPairSlot.containsProject(child) ||
          StringPairSlot.containsProject(child)
        )
      then None
      else FilterBinding.slot(child, slot, predicate)
    }

  private[execution] def infoOf(op: PhysicalOp): PartitioningInfo = op match
    case PhysicalOp.Filter(child, _, _) => infoOf(child)
    case PhysicalOp.Project(child, _) => infoOf(child)
    case PhysicalOp.Pipeline(child, _) => infoOf(child)
    case union: PhysicalOp.Union =>
      UnionLowering.info(union, infoOf, layoutOf(op.kind))
    case PhysicalOp.Dedupe(_) => hashed(op.kind)
    case column @ PhysicalOp.Column(child, _) =>
      infoOf(child).withoutPairDistribution.copy(layout = layoutOf(column.kind))
    case PhysicalOp.MapValue(child, _) => infoOf(child)
    case PhysicalOp.IntLongMapValue(child, _) => infoOf(child)
    case PhysicalOp.MapKey(child, _) => infoOf(child).withoutPairDistribution
    case PhysicalOp.Sort(_, SortForm.SortByIntKey) | PhysicalOp.Sort(_, SortForm.SortByLongKey) =>
      SortLowering.info(shuffleWidth, layoutOf(PhysicalOp.Kind.Pairs))
    case PhysicalOp.Sort(_, SortForm.SortByIntValueDesc) =>
      SortLowering.infoValueDesc(shuffleWidth, layoutOf(PhysicalOp.Kind.Pairs))
    case PhysicalOp.Sort(_, SortForm.SortByStringKey) =>
      SortLowering.info(shuffleWidth, layoutOf(PhysicalOp.Kind.StringPairs))
    case PhysicalOp.Sort(_, SortForm.SortByLongValueDesc) =>
      SortLowering.infoValueDesc(shuffleWidth, layoutOf(PhysicalOp.Kind.LongPairs))
    case PhysicalOp.Sort(_, SortForm.SortByStringValueDesc) =>
      SortLowering.infoValueDesc(shuffleWidth, layoutOf(PhysicalOp.Kind.StringPairs))
    case PhysicalOp.Sort(_, SortForm.SortByIntLongKey) =>
      SortLowering.info(shuffleWidth, layoutOf(PhysicalOp.Kind.Pairs))
    case PhysicalOp.Sort(_, SortForm.SortByIntLongValueDesc) =>
      SortLowering.infoValueDesc(shuffleWidth, layoutOf(PhysicalOp.Kind.Pairs))
    case PhysicalOp.Agg(_, AggForm.HashAggregate(_), _) |
        PhysicalOp.Agg(_, AggForm.LongHashAggregate, _) =>
      hashed(PhysicalOp.Kind.Pairs)
    case PhysicalOp.Agg(_, AggForm.StringHashAggregate, _) =>
      hashed(PhysicalOp.Kind.StringPairs)
    case group @ PhysicalOp.Agg(_, AggForm.GroupByKey, _) =>
      hashed(group.kind)
    case PhysicalOp.Agg(child, AggForm.GroupedDecode, _) => infoOf(child)
    case count @ PhysicalOp.Agg(_, AggForm.CountByKey, _) =>
      hashed(count.kind)
    case PhysicalOp.Agg(_, AggForm.CountSum, _) =>
      hashed(PhysicalOp.Kind.CountSums)
    case PhysicalOp.Agg(_, AggForm.LongCountSum, _) =>
      hashed(PhysicalOp.Kind.LongCountSums)
    case PhysicalOp.Agg(_, AggForm.StringCountSum, _) =>
      hashed(PhysicalOp.Kind.StringCountSums)
    case PhysicalOp.Agg(_, AggForm.IntLongHashAggregate, _) =>
      hashed(PhysicalOp.Kind.Pairs)
    case PhysicalOp.Agg(_, AggForm.IntLongCountSum, _) =>
      hashed(PhysicalOp.Kind.CountSums)
    case PhysicalOp.Agg(_, AggForm.IntExtremum(_), _) =>
      hashed(PhysicalOp.Kind.Pairs)
    case PhysicalOp.WideFilter(child, _, _) => infoOf(child)
    case PhysicalOp.WideProject(child, _, _) => infoOf(child)
    case join: PhysicalOp.WideJoin =>
      if join.strategy.broadcast then
        narrow(Distribution.Unknown(1), layoutOf(PhysicalOp.Kind.Columns))
      else hashColumns(join.leftKey)
    case group: PhysicalOp.WideGroup =>
      hashColumns(group.key)
    case list: PhysicalOp.WideGroupList =>
      list.keys.headOption match
        case Some(key) => hashColumns(key)
        case None => narrow(Distribution.Unknown(1), layoutOf(PhysicalOp.Kind.Columns))
    case _: PhysicalOp.WideSort | _: PhysicalOp.WideLimit | _: PhysicalOp.WideDistinct |
        _: PhysicalOp.WideSetOp | _: PhysicalOp.WideWindow =>
      narrow(Distribution.Unknown(1), layoutOf(PhysicalOp.Kind.Columns))
    case _: PhysicalOp.JoinProbeSum =>
      hashed(PhysicalOp.Kind.IntLongSums)
    case PhysicalOp.Exchange(_) =>
      throw new IllegalStateException("exchange is only a child of aggregate or join")
    case PhysicalOp.Scan(kind, partitions) =>
      narrow(Distribution.Unknown(partitions.length), layoutOf(kind))
    case join =>
      JoinLowering.info(join, infoOf, layoutOf, hashed)

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private[execution] def stringResult(value: Any): String = value match
    case null => null
    case text: String => text
    case other =>
      throw new ColumnarFallback(
        s"columnar string map expected a String, found ${other.getClass.getName}",
      )

  protected def narrow(distribution: Distribution, chosen: Layout): PartitioningInfo =
    PartitioningInfo(distribution, OrderingTag.Unsorted, chosen)

  protected def hashed(kind: PhysicalOp.Kind): PartitioningInfo =
    PartitioningInfo(
      Distribution.Hash(shuffleWidth, PartitioningInfo.RowKeyOrdinals),
      OrderingTag.Unsorted,
      layoutOf(kind),
    )

  /** Hash-partitioned wide join output, keyed by the surviving left key ordinal. */
  private def hashColumns(key: Int): PartitioningInfo =
    PartitioningInfo(
      Distribution.Hash(shuffleWidth, Seq(key)),
      OrderingTag.Unsorted,
      layoutOf(PhysicalOp.Kind.Columns),
    )

  /** String plans name the dictionary layout. String pairs and string joins name their columns. */
  protected def layoutOf(kind: PhysicalOp.Kind): Layout = kind match
    case PhysicalOp.Kind.Strings => Layout.Utf8Dict(batchSize)
    case PhysicalOp.Kind.StringPairs => Layout.StringPair(batchSize)
    case PhysicalOp.Kind.StringTriples | PhysicalOp.Kind.StringOuter =>
      Layout.StringTriple(batchSize)
    case PhysicalOp.Kind.GroupedInts => Layout.GroupedInt(batchSize)
    case PhysicalOp.Kind.GroupedStrings =>
      Layout.GroupedString(batchSize)
    case PhysicalOp.Kind.GroupedLongs =>
      Layout.GroupedLong(batchSize)
    case PhysicalOp.Kind.GroupedIntLongs =>
      Layout.GroupedIntLong(batchSize)
    case PhysicalOp.Kind.Ints | PhysicalOp.Kind.Longs | PhysicalOp.Kind.Floats |
        PhysicalOp.Kind.Bools | PhysicalOp.Kind.Pairs | PhysicalOp.Kind.Triples |
        PhysicalOp.Kind.LongPairs | PhysicalOp.Kind.LongCounts | PhysicalOp.Kind.LongTriples |
        PhysicalOp.Kind.LongOuter | PhysicalOp.Kind.CountSums | PhysicalOp.Kind.LongCountSums |
        PhysicalOp.Kind.StringCountSums | PhysicalOp.Kind.IntLongSums |
        PhysicalOp.Kind.IntLongTriples | PhysicalOp.Kind.IntLongOuter | PhysicalOp.Kind.Float32s |
        PhysicalOp.Kind.Columns =>
      Layout.Columnar(batchSize)

  /**
   * Runs `body` with `query` visible to [[batchSize]], [[parallelism]], and [[shuffleWidth]], and
   * with [[MorselScheduler]] object methods bound to [[QueryContext.morsels]]. Layout and kernel
   * helpers still take `Plan => Option[PhysicalOp]`, so the active query is scoped here rather
   * than added to that function type. Nested calls restore the previous query and executor.
   * Outside this scope those helpers read `ScarletConf.get`, and morsel work uses the process
   * compatibility pool, which is what tests and benches that call them directly expect.
   */
  private[execution] def inQuery[A](query: QueryContext)(body: => A): A =
    MorselScheduler.using(query.morsels) {
      val previous = activeQuery.get()
      activeQuery.set(query)
      try QueryContext.withMetrics(query)(body)
      finally
        if previous == null then activeQuery.remove() else activeQuery.set(previous)
    }

  private val activeQuery = new ThreadLocal[QueryContext]

  private[execution] def activeQueryContext: QueryContext =
    val query = activeQuery.get()
    if query == null then QueryContext.compatibility else query

  private[execution] def activeConf: ScarletConf =
    activeQueryContext.conf

  private[execution] def batchSize: Int =
    val size = activeConf.columnarBatchSize
    require(size > 0, s"columnar batch size must be positive, got $size")
    size

  private[execution] def parallelism: Int =
    val workers = activeConf.threadPoolSize
    require(workers > 0, s"thread pool size must be positive, got $workers")
    workers

  /**
   * Shuffle width of the query currently inside [[ColumnarPlanner.lower]] or a try-path. Outside
   * that scope this is `ScarletConf.get.defaultShufflePartitions`.
   */
  private[execution] def shuffleWidth: Int =
    val width = activeConf.defaultShufflePartitions
    require(width > 0, s"shuffle partitions must be positive, got $width")
    width

  /**
   * One float32 filter or one `Float => Float` map; two or more steps stay on rows.
   * `ProjectBinding.elementKind` stays false, so this never enters the double pipeline.
   */
  private def float32Steps(
      child: PhysicalOp,
      steps: List[ColumnarPlanner.ElementStep],
  ): Option[PhysicalOp] =
    steps match
      case List(ColumnarPlanner.ElementStep.Filter(predicate)) =>
        FilterBinding.fixed(child, PhysicalOp.Slot.Element, predicate)
      case List(ColumnarPlanner.ElementStep.Project(mapper))
          if FunctionWitness.declaredElement(child.kind, mapper) =>
        ProjectBinding.project(child, mapper)
      case _ =>
        None
