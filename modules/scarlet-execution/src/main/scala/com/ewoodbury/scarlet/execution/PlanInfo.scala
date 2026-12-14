package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.*

import ColumnarPlanner.{batchSize, shuffleWidth}

/** Partitioning and layout of a planned [[PhysicalOp]], read by the planner and by take. */
@SuppressWarnings(Array("org.wartremover.warts.Throw"))
private[execution] object PlanInfo:

  private[execution] def infoOf(op: PhysicalOp): PartitioningInfo = op match
    case PhysicalOp.Filter(child, _, _) => infoOf(child)
    case PhysicalOp.Project(child, _) => infoOf(child)
    case PhysicalOp.Pipeline(child, _) => infoOf(child)
    case union: PhysicalOp.Union =>
      PlanSort.info(union, infoOf, layoutOf(op.kind))
    case PhysicalOp.Dedupe(_) => hashed(op.kind)
    case column @ PhysicalOp.Column(child, _) =>
      infoOf(child).withoutPairDistribution.copy(layout = layoutOf(column.kind))
    case PhysicalOp.MapValue(child, _) => infoOf(child)
    case PhysicalOp.IntLongMapValue(child, _) => infoOf(child)
    case PhysicalOp.MapKey(child, _) => infoOf(child).withoutPairDistribution
    case PhysicalOp.Sort(
          _,
          SortForm.SortByIntKey | SortForm.SortByLongKey | SortForm.SortByIntLongKey,
        ) =>
      PlanSort.info(shuffleWidth, layoutOf(PhysicalOp.Kind.Pairs))
    case PhysicalOp.Sort(_, SortForm.SortByIntValueDesc | SortForm.SortByIntLongValueDesc) =>
      PlanSort.infoValueDesc(shuffleWidth, layoutOf(PhysicalOp.Kind.Pairs))
    case PhysicalOp.Sort(_, SortForm.SortByStringKey) =>
      PlanSort.info(shuffleWidth, layoutOf(PhysicalOp.Kind.StringPairs))
    case PhysicalOp.Sort(_, SortForm.SortByLongValueDesc) =>
      PlanSort.infoValueDesc(shuffleWidth, layoutOf(PhysicalOp.Kind.LongPairs))
    case PhysicalOp.Sort(_, SortForm.SortByStringValueDesc) =>
      PlanSort.infoValueDesc(shuffleWidth, layoutOf(PhysicalOp.Kind.StringPairs))
    case PhysicalOp.Agg(
          _,
          AggForm.HashAggregate(_) | AggForm.LongHashAggregate | AggForm.IntLongHashAggregate |
          AggForm.IntExtremum(_),
          _,
        ) =>
      hashed(PhysicalOp.Kind.Pairs)
    case PhysicalOp.Agg(_, AggForm.StringHashAggregate, _) =>
      hashed(PhysicalOp.Kind.StringPairs)
    case group @ PhysicalOp.Agg(_, AggForm.GroupByKey, _) =>
      hashed(group.kind)
    case PhysicalOp.Agg(child, AggForm.GroupedDecode, _) => infoOf(child)
    case count @ PhysicalOp.Agg(_, AggForm.CountByKey, _) =>
      hashed(count.kind)
    case PhysicalOp.Agg(_, AggForm.CountSum | AggForm.IntLongCountSum, _) =>
      hashed(PhysicalOp.Kind.CountSums)
    case PhysicalOp.Agg(_, AggForm.LongCountSum, _) =>
      hashed(PhysicalOp.Kind.LongCountSums)
    case PhysicalOp.Agg(_, AggForm.StringCountSum, _) =>
      hashed(PhysicalOp.Kind.StringCountSums)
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
      PlanJoin.info(join, infoOf, layoutOf, hashed)

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private[execution] def stringResult(value: Any): String = value match
    case null => null
    case text: String => text
    case other =>
      throw new ColumnarFallback(
        s"columnar string map expected a String, found ${other.getClass.getName}",
      )

  def narrow(distribution: Distribution, chosen: Layout): PartitioningInfo =
    PartitioningInfo(distribution, OrderingTag.Unsorted, chosen)

  def hashed(kind: PhysicalOp.Kind): PartitioningInfo =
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
  def layoutOf(kind: PhysicalOp.Kind): Layout = kind match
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
    case _ => Layout.Columnar(batchSize)
