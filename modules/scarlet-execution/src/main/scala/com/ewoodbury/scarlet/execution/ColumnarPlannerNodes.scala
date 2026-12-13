package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.*
import com.ewoodbury.scarlet.core.{AggKind, ColumnPick, Plan, Rel, ScarletConf}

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
          lowerChild(source).flatMap(PlanAggregate.group)
        case AggKind.CountByKey =>
          PlanAggregate.planCount(source, lowerChild)
        case AggKind.ReduceByKey(fn) =>
          JoinProbeAggregate
            .lower(source, fn, lowerChild)
            .orElse(PlanAggregate.planReduce(source, fn, lowerChild))
        case AggKind.CountSumInt | AggKind.CountSumLong | AggKind.CountSumString |
            AggKind.CountSumIntLong =>
          PlanAggregate.planCountSum(source, kind, lowerChild)
        case AggKind.Extremum(minimum) =>
          PlanAggregate.planExtremum(source, minimum, lowerChild)
    case Plan.RelOp(Rel.Project(_, _, Some(ColumnPick.Key)), Vector(grouped)) =>
      grouped match
        case Plan.RelOp(Rel.Aggregate(_, _, _, Some(AggKind.GroupByKey)), Vector(source)) =>
          PlanAggregate.groupKeys(source, lowerChild)
        case source =>
          PlanAggregate.project(source, 0, lowerChild)
    case Plan.RelOp(Rel.Project(_, _, Some(ColumnPick.Value)), Vector(source)) =>
      PlanAggregate.project(source, 1, lowerChild)
    case Plan.RelOp(rel, sources) if sources.nonEmpty =>
      val (op, rest) = RelStage.physical(rel, sources)
      if rest.nonEmpty then None else op
    case _: Plan.RelOp[?] => None
    case other => PlanNarrow.lower(other, lowerChild)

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
