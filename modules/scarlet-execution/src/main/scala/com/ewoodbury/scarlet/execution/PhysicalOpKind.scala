package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.execution.schema.KernelChoice

import PhysicalOp.*

/**
 * Output kind of a [[PhysicalOp]]. Kept beside the enum so [[PhysicalOp]] stays under the
 * 1200-line cap.
 */
private[execution] object PhysicalOpKind:

  def of(op: PhysicalOp): PhysicalOp.Kind = op match
    case Scan(sourceKind, _) => sourceKind
    case Filter(child, _) => child.kind
    case Project(child) => child.kind
    case Pipeline(child, _) => child.kind
    case Union(left, _) => left.kind
    case WideDistinct(child) => child.kind
    case WideIntersect(left, _, _) => left.kind
    case WideExcept(left, _, _) => left.kind
    case WideWindow(child, _, _, _, _) => child.kind
    case Dedupe(child) => child.kind
    case Exchange(child) => child.kind
    case Column(child, ordinal) =>
      if (IntLongParents.widened(child)) then
        if (ordinal == 0) then PhysicalOp.Kind.Ints else PhysicalOp.Kind.Longs
      else
        child.kind match
          case PhysicalOp.Kind.LongPairs => PhysicalOp.Kind.Longs
          case PhysicalOp.Kind.LongCounts if ordinal == 0 => PhysicalOp.Kind.Longs
          case PhysicalOp.Kind.StringPairs if ordinal == 0 => PhysicalOp.Kind.Strings
          case PhysicalOp.Kind.StringPairs => PhysicalOp.Kind.Ints
          case _ => PhysicalOp.Kind.Ints
    case MapValue(child) =>
      child.kind match
        case PhysicalOp.Kind.LongPairs => PhysicalOp.Kind.LongPairs
        case PhysicalOp.Kind.StringPairs => PhysicalOp.Kind.StringPairs
        case _ => PhysicalOp.Kind.Pairs
    case IntLongMapValue(child) => child.kind
    case MapKey(_) => PhysicalOp.Kind.Pairs
    case Sort(_, SortForm.SortByIntKey | SortForm.SortByIntValueDesc) =>
      PhysicalOp.Kind.Pairs
    case Sort(_, SortForm.SortByLongKey | SortForm.SortByLongValueDesc) =>
      PhysicalOp.Kind.LongPairs
    case Sort(_, SortForm.SortByStringKey | SortForm.SortByStringValueDesc) =>
      PhysicalOp.Kind.StringPairs
    case Agg(_, AggForm.HashAggregate(_)) => PhysicalOp.Kind.Pairs
    case Agg(_, AggForm.LongHashAggregate) => PhysicalOp.Kind.LongPairs
    case Agg(_, AggForm.StringHashAggregate) => PhysicalOp.Kind.StringPairs
    case Agg(child, AggForm.GroupByKey)
        if PhysicalSchema.isIntLong(child.schema) && (child.kind eq PhysicalOp.Kind.Pairs) =>
      PhysicalOp.Kind.GroupedIntLongs
    case Agg(child, AggForm.GroupByKey) =>
      child.kind match
        case PhysicalOp.Kind.Pairs => PhysicalOp.Kind.GroupedInts
        case PhysicalOp.Kind.StringPairs => PhysicalOp.Kind.GroupedStrings
        case PhysicalOp.Kind.LongPairs => PhysicalOp.Kind.GroupedLongs
        case other =>
          throw new IllegalStateException(
            s"groupByKey column is $other, expected int, long, or string pairs",
          )
    case Agg(child, AggForm.GroupedDecode) => child.kind
    case Agg(TypedJoin(_, _, KernelChoice.HashJoin, _), AggForm.CountByKey) =>
      PhysicalOp.Kind.Pairs
    case Agg(child, AggForm.CountByKey) =>
      if (PhysicalSchema.isIntLong(child.schema)) then PhysicalOp.Kind.Pairs
      else
        child.kind match
          case PhysicalOp.Kind.Pairs => PhysicalOp.Kind.Pairs
          case PhysicalOp.Kind.LongPairs => PhysicalOp.Kind.LongCounts
          case PhysicalOp.Kind.StringPairs => PhysicalOp.Kind.StringPairs
          case other =>
            throw new IllegalStateException(
              s"countByKey column is $other, expected int, long, or string pairs",
            )
    case Agg(_, AggForm.CountSum) => PhysicalOp.Kind.CountSums
    case Agg(_, AggForm.IntExtremum(_)) => PhysicalOp.Kind.Pairs
    case Agg(_, AggForm.LongCountSum) => PhysicalOp.Kind.LongCountSums
    case Agg(_, AggForm.StringCountSum) => PhysicalOp.Kind.StringCountSums
    case Agg(_, AggForm.IntLongHashAggregate) => PhysicalOp.Kind.Pairs
    case Agg(_, AggForm.IntLongCountSum) => PhysicalOp.Kind.CountSums
    case Sort(_, SortForm.SortByIntLongKey | SortForm.SortByIntLongValueDesc) =>
      PhysicalOp.Kind.Pairs
    case TypedJoin(_, _, choice, _) => JoinNode.outputKind(choice)
    case JoinProbeSum(_, _, _) => PhysicalOp.Kind.IntLongSums
    case WideFilter(child, _, _) => child.kind
    case WideProject(child, _, _) => child.kind
    case WideSort(child, _) => child.kind
    case WideLimit(child, _, _) => child.kind
    case WideHashJoin(_, _, _, _) | WideBroadcastJoin(_, _, _, _) | WideHashLeftJoin(_, _, _, _) |
        WideBroadcastLeftJoin(_, _, _, _) | WideGroup(_, _, _, _, _, _) | WideGroupList(_, _, _) =>
      PhysicalOp.Kind.Columns
