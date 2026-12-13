package com.ewoodbury.scarlet.execution.schema

import com.ewoodbury.scarlet.core.Plan
import com.ewoodbury.scarlet.execution.{
  AggForm,
  ColumnarPlanner,
  PhysicalOp,
  QueryContext,
  SortForm,
}

/**
 * Tags the root [[ColumnarPlanner.lower]] returns today.
 *
 * This is not the binder. It does not choose a kernel, and it does not change lowering.
 * [[scala.None]] means lowering refused the plan. Refuse is not a [[KernelChoice]].
 */
private[execution] object Describe:

  /** Lowered root and the tag for that root. */
  final case class Described(root: PhysicalOp, choice: KernelChoice)

  def describe(plan: Plan[_], query: QueryContext): Option[Described] =
    ColumnarPlanner.lower(plan, query).map { root =>
      Described(root, choice(root))
    }

  /**
   * Tag an already lowered root.
   *
   * Same match as [[describe]]. Does not call [[ColumnarPlanner.lower]], so a parent can compare a
   * binder tag while it is itself inside that lower.
   */
  private[execution] def tag(root: PhysicalOp): KernelChoice = choice(root)

  /**
   * Tag `root`. A hash aggregate reports the tag its builder stored.
   * [[PhysicalOp.HashAggregateTag.IntHash]] is [[KernelChoice.IntHashAggregate]] even when the
   * child schema is `[Int32, Int64]`. [[PhysicalOp.HashAggregateTag.IntLongSum]] is
   * [[KernelChoice.IntLongProjectSum]]. A count whose child is an int hash join is
   * [[KernelChoice.CountThroughProbe]]. Every other root keeps its class name. The distinct class
   * is [[PhysicalOp.Dedupe]].
   */
  private def choice(root: PhysicalOp): KernelChoice = root match
    case PhysicalOp.Agg(_, AggForm.HashAggregate(tag), _) =>
      tag match
        case PhysicalOp.HashAggregateTag.IntHash => KernelChoice.IntHashAggregate
        case PhysicalOp.HashAggregateTag.IntLongSum => KernelChoice.IntLongProjectSum
    case PhysicalOp.Agg(
          PhysicalOp.TypedJoin(_, _, KernelChoice.HashJoin, _, _),
          AggForm.CountByKey,
          _,
        ) =>
      KernelChoice.CountThroughProbe
    case PhysicalOp.Agg(_, AggForm.LongHashAggregate, _) => KernelChoice.LongHashAggregate
    case PhysicalOp.Agg(_, AggForm.IntLongHashAggregate, _) => KernelChoice.IntLongHashAggregate
    case PhysicalOp.Agg(_, AggForm.StringHashAggregate, _) => KernelChoice.StringHashAggregate
    case PhysicalOp.Agg(_, AggForm.CountByKey, _) => KernelChoice.CountByKey
    case PhysicalOp.Agg(_, AggForm.CountSum, _) | PhysicalOp.Agg(_, AggForm.LongCountSum, _) |
        PhysicalOp.Agg(_, AggForm.StringCountSum, _) |
        PhysicalOp.Agg(_, AggForm.IntLongCountSum, _) =>
      KernelChoice.CountSum
    case _: PhysicalOp.JoinProbeSum => KernelChoice.JoinProbeSum
    case PhysicalOp.Sort(_, SortForm.SortByIntKey) => KernelChoice.SortByIntKey
    case PhysicalOp.Sort(_, SortForm.SortByIntValueDesc) => KernelChoice.SortByIntValueDesc
    case PhysicalOp.Sort(_, SortForm.SortByLongKey) => KernelChoice.SortByLongKey
    case PhysicalOp.Sort(_, SortForm.SortByStringKey) => KernelChoice.SortByStringKey
    case PhysicalOp.Sort(_, SortForm.SortByLongValueDesc) => KernelChoice.SortByLongValueDesc
    case PhysicalOp.Sort(_, SortForm.SortByStringValueDesc) => KernelChoice.SortByStringValueDesc
    case PhysicalOp.Sort(_, SortForm.SortByIntLongKey) => KernelChoice.SortByIntLongKey
    case PhysicalOp.Sort(_, SortForm.SortByIntLongValueDesc) => KernelChoice.SortByIntLongValueDesc
    case PhysicalOp.Agg(_, AggForm.GroupByKey, _) => KernelChoice.GroupByKey
    case PhysicalOp.Agg(_, AggForm.GroupedDecode, _) => KernelChoice.GroupedDecode
    case _: PhysicalOp.Dedupe => KernelChoice.Dedupe
    case PhysicalOp.TypedJoin(_, _, choice, _, _) => choice
    case _: PhysicalOp.Scan => KernelChoice.Scan
    case _: PhysicalOp.Filter => KernelChoice.Filter
    case _: PhysicalOp.Project => KernelChoice.Project
    case _: PhysicalOp.Column => KernelChoice.Column
    case _: PhysicalOp.MapValue => KernelChoice.MapValue
    case _: PhysicalOp.IntLongMapValue => KernelChoice.IntLongMapValue
    case _: PhysicalOp.MapKey => KernelChoice.MapKey
    case _: PhysicalOp.Pipeline => KernelChoice.Pipeline
    case _: PhysicalOp.Union => KernelChoice.Union
    case _: PhysicalOp.Exchange => KernelChoice.Exchange
    case PhysicalOp.Agg(_, AggForm.IntExtremum(_), _) => KernelChoice.IntExtremum
    case _: PhysicalOp.WideFilter => KernelChoice.Filter
    case _: PhysicalOp.WideProject => KernelChoice.Project
    case PhysicalOp.WideJoin(_, _, _, _, strategy) =>
      if strategy.broadcast then KernelChoice.BroadcastJoin else KernelChoice.HashJoin
    case _: PhysicalOp.WideGroup | _: PhysicalOp.WideGroupList =>
      KernelChoice.IntHashAggregate
    case _: PhysicalOp.WideSort => KernelChoice.SortByLongKey
    case _: PhysicalOp.WideLimit => KernelChoice.Project
    case _: PhysicalOp.WideDistinct => KernelChoice.Dedupe
    case _: PhysicalOp.WideSetOp => KernelChoice.Dedupe
    case _: PhysicalOp.WideWindow => KernelChoice.SortByLongKey
