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
    case SortByIntKey(_) => PhysicalOp.Kind.Pairs
    case SortByIntValueDesc(_) => PhysicalOp.Kind.Pairs
    case SortByLongKey(_) => PhysicalOp.Kind.LongPairs
    case SortByStringKey(_) => PhysicalOp.Kind.StringPairs
    case SortByLongValueDesc(_) => PhysicalOp.Kind.LongPairs
    case SortByStringValueDesc(_) => PhysicalOp.Kind.StringPairs
    case HashAggregate(_, _) => PhysicalOp.Kind.Pairs
    case LongHashAggregate(_) => PhysicalOp.Kind.LongPairs
    case StringHashAggregate(_) => PhysicalOp.Kind.StringPairs
    case GroupByKey(child)
        if PhysicalSchema.isIntLong(child.schema) && (child.kind eq PhysicalOp.Kind.Pairs) =>
      PhysicalOp.Kind.GroupedIntLongs
    case GroupByKey(child) =>
      child.kind match
        case PhysicalOp.Kind.Pairs => PhysicalOp.Kind.GroupedInts
        case PhysicalOp.Kind.StringPairs => PhysicalOp.Kind.GroupedStrings
        case PhysicalOp.Kind.LongPairs => PhysicalOp.Kind.GroupedLongs
        case other =>
          throw new IllegalStateException(
            s"groupByKey column is $other, expected int, long, or string pairs",
          )
    case GroupedDecode(child) => child.kind
    case CountByKey(TypedJoin(_, _, KernelChoice.HashJoin, _)) => PhysicalOp.Kind.Pairs
    case CountByKey(child) =>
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
    case CountSum(_) => PhysicalOp.Kind.CountSums
    case IntExtremum(_, _) => PhysicalOp.Kind.Pairs
    case LongCountSum(_) => PhysicalOp.Kind.LongCountSums
    case StringCountSum(_) => PhysicalOp.Kind.StringCountSums
    case IntLongHashAggregate(_) => PhysicalOp.Kind.Pairs
    case IntLongCountSum(_) => PhysicalOp.Kind.CountSums
    case SortByIntLongKey(_) | SortByIntLongValueDesc(_) => PhysicalOp.Kind.Pairs
    case TypedJoin(_, _, choice, _) => JoinNode.outputKind(choice)
    case JoinProbeSum(_, _, _) => PhysicalOp.Kind.IntLongSums
    case WideFilter(child, _, _) => child.kind
    case WideProject(child, _, _) => child.kind
    case WideSort(child, _) => child.kind
    case WideLimit(child, _, _) => child.kind
    case WideHashJoin(_, _, _, _) | WideBroadcastJoin(_, _, _, _) | WideHashLeftJoin(_, _, _, _) |
        WideBroadcastLeftJoin(_, _, _, _) | WideGroup(_, _, _, _, _, _) | WideGroupList(_, _, _) =>
      PhysicalOp.Kind.Columns
