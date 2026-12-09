package com.ewoodbury.scarlet.execution

import PhysicalOp.*

/**
 * Shape string of a [[PhysicalOp]]. Kept beside the enum so [[PhysicalOp]] stays under the
 * 1200-line cap.
 */
private[execution] object PhysicalOpShape:

  def of(op: PhysicalOp): String = op match
    case Scan(_, _) => "Scan"
    case Filter(child, slot) => s"${slot.label}(${child.shape})"
    case Project(child) => s"Project(${child.shape})"
    case Pipeline(child, steps) => s"Pipeline${steps.size}(${child.shape})"
    case Union(left, right) => s"Union(${left.shape}, ${right.shape})"
    case WideDistinct(child) => s"WideDistinct(${child.shape})"
    case WideIntersect(left, right, _) => s"WideIntersect(${left.shape}, ${right.shape})"
    case WideExcept(left, right, _) => s"WideExcept(${left.shape}, ${right.shape})"
    case WideWindow(child, _, _, _, _) => s"WideWindow(${child.shape})"
    case Dedupe(child) => s"Dedupe(${child.shape})"
    case Exchange(child) => s"Exchange(${child.shape})"
    case Column(child, columnOrdinal) =>
      val label = columnOrdinal match
        case 0 => "Key"
        case 1 => "Value"
        case other => s"Column$other"
      s"$label(${child.shape})"
    case MapValue(child) => s"MapValue(${child.shape})"
    case IntLongMapValue(child) => s"IntLongMapValue(${child.shape})"
    case MapKey(child) => s"MapKey(${child.shape})"
    case SortByIntKey(child) => s"SortByIntKey(${child.shape})"
    case SortByIntValueDesc(child) => s"SortByIntValueDesc(${child.shape})"
    case SortByLongKey(child) => s"SortByLongKey(${child.shape})"
    case SortByStringKey(child) => s"SortByStringKey(${child.shape})"
    case SortByLongValueDesc(child) => s"SortByLongValueDesc(${child.shape})"
    case SortByStringValueDesc(child) => s"SortByStringValueDesc(${child.shape})"
    case HashAggregate(child, _) => s"HashAggregate(${child.shape})"
    case LongHashAggregate(child) => s"LongHashAggregate(${child.shape})"
    case StringHashAggregate(child) => s"StringHashAggregate(${child.shape})"
    case GroupByKey(child) => s"GroupByKey(${child.shape})"
    case GroupedDecode(child) => s"GroupedDecode(${child.shape})"
    case CountByKey(child) => s"CountByKey(${child.shape})"
    case CountSum(child) => s"CountSum(${child.shape})"
    case IntExtremum(child, minimum) =>
      val which = if (minimum) then "min" else "max"
      s"IntExtremum(${child.shape},$which)"
    case LongCountSum(child) => s"LongCountSum(${child.shape})"
    case StringCountSum(child) => s"StringCountSum(${child.shape})"
    case IntLongHashAggregate(child) => s"IntLongHashAggregate(${child.shape})"
    case IntLongCountSum(child) => s"IntLongCountSum(${child.shape})"
    case SortByIntLongKey(child) => s"SortByIntLongKey(${child.shape})"
    case SortByIntLongValueDesc(child) => s"SortByIntLongValueDesc(${child.shape})"
    case IntLongHashJoin(left, right) => s"IntLongHashJoin(${left.shape}, ${right.shape})"
    case IntLongHashLeftOuter(left, right) =>
      s"IntLongHashLeftOuter(${left.shape}, ${right.shape})"
    case IntLongHashRightOuter(left, right) =>
      s"IntLongHashRightOuter(${left.shape}, ${right.shape})"
    case IntLongHashFullOuter(left, right) =>
      s"IntLongHashFullOuter(${left.shape}, ${right.shape})"
    case IntLongBroadcastJoin(left, right, _) =>
      s"IntLongBroadcastJoin(${left.shape}, ${right.shape})"
    case IntLongBroadcastLeftOuter(left, right) =>
      s"IntLongBroadcastLeftOuter(${left.shape}, ${right.shape})"
    case IntLongBroadcastRightOuter(left, right) =>
      s"IntLongBroadcastRightOuter(${left.shape}, ${right.shape})"
    case IntLongBroadcastFullOuter(left, right) =>
      s"IntLongBroadcastFullOuter(${left.shape}, ${right.shape})"
    case IntLongSortMergeJoin(left, right) =>
      s"IntLongSortMergeJoin(${left.shape}, ${right.shape})"
    case IntLongSortMergeLeftOuter(left, right) =>
      s"IntLongSortMergeLeftOuter(${left.shape}, ${right.shape})"
    case IntLongSortMergeRightOuter(left, right) =>
      s"IntLongSortMergeRightOuter(${left.shape}, ${right.shape})"
    case IntLongSortMergeFullOuter(left, right) =>
      s"IntLongSortMergeFullOuter(${left.shape}, ${right.shape})"
    case HashJoin(left, right) => s"HashJoin(${left.shape}, ${right.shape})"
    case JoinProbeSum(left, right, measure) =>
      val side = measure match
        case PhysicalOp.ProbeMeasure.Left => "Left"
        case PhysicalOp.ProbeMeasure.Right => "Right"
      s"JoinProbeSum$side(${left.shape}, ${right.shape})"
    case LongHashJoin(left, right) => s"LongHashJoin(${left.shape}, ${right.shape})"
    case LongBroadcastJoin(left, right, _) =>
      s"LongBroadcastJoin(${left.shape}, ${right.shape})"
    case LongSortMergeJoin(left, right) =>
      s"LongSortMergeJoin(${left.shape}, ${right.shape})"
    case StringHashJoin(left, right) => s"StringHashJoin(${left.shape}, ${right.shape})"
    case StringBroadcastJoin(left, right, _) =>
      s"StringBroadcastJoin(${left.shape}, ${right.shape})"
    case StringSortMergeJoin(left, right) =>
      s"StringSortMergeJoin(${left.shape}, ${right.shape})"
    case SortMergeJoin(left, right) => s"SortMergeJoin(${left.shape}, ${right.shape})"
    case SortMergeLeftOuter(left, right) => s"SortMergeLeftOuter(${left.shape}, ${right.shape})"
    case SortMergeRightOuter(left, right) => s"SortMergeRightOuter(${left.shape}, ${right.shape})"
    case SortMergeFullOuter(left, right) => s"SortMergeFullOuter(${left.shape}, ${right.shape})"
    case HashLeftOuter(left, right) => s"HashLeftOuter(${left.shape}, ${right.shape})"
    case HashRightOuter(left, right) => s"HashRightOuter(${left.shape}, ${right.shape})"
    case BroadcastJoin(left, right, _) => s"BroadcastJoin(${left.shape}, ${right.shape})"
    case BroadcastLeftOuter(left, right) => s"BroadcastLeftOuter(${left.shape}, ${right.shape})"
    case BroadcastRightOuter(left, right) => s"BroadcastRightOuter(${left.shape}, ${right.shape})"
    case HashFullOuter(left, right) => s"HashFullOuter(${left.shape}, ${right.shape})"
    case BroadcastFullOuter(left, right) => s"BroadcastFullOuter(${left.shape}, ${right.shape})"
    case LongHashLeftOuter(left, right) => s"LongHashLeftOuter(${left.shape}, ${right.shape})"
    case LongHashRightOuter(left, right) => s"LongHashRightOuter(${left.shape}, ${right.shape})"
    case LongHashFullOuter(left, right) => s"LongHashFullOuter(${left.shape}, ${right.shape})"
    case LongBroadcastLeftOuter(left, right) =>
      s"LongBroadcastLeftOuter(${left.shape}, ${right.shape})"
    case LongBroadcastRightOuter(left, right) =>
      s"LongBroadcastRightOuter(${left.shape}, ${right.shape})"
    case LongBroadcastFullOuter(left, right) =>
      s"LongBroadcastFullOuter(${left.shape}, ${right.shape})"
    case LongSortMergeLeftOuter(left, right) =>
      s"LongSortMergeLeftOuter(${left.shape}, ${right.shape})"
    case LongSortMergeRightOuter(left, right) =>
      s"LongSortMergeRightOuter(${left.shape}, ${right.shape})"
    case LongSortMergeFullOuter(left, right) =>
      s"LongSortMergeFullOuter(${left.shape}, ${right.shape})"
    case StringHashLeftOuter(left, right) => s"StringHashLeftOuter(${left.shape}, ${right.shape})"
    case StringHashRightOuter(left, right) =>
      s"StringHashRightOuter(${left.shape}, ${right.shape})"
    case StringHashFullOuter(left, right) => s"StringHashFullOuter(${left.shape}, ${right.shape})"
    case StringBroadcastLeftOuter(left, right) =>
      s"StringBroadcastLeftOuter(${left.shape}, ${right.shape})"
    case StringBroadcastRightOuter(left, right) =>
      s"StringBroadcastRightOuter(${left.shape}, ${right.shape})"
    case StringBroadcastFullOuter(left, right) =>
      s"StringBroadcastFullOuter(${left.shape}, ${right.shape})"
    case StringSortMergeLeftOuter(left, right) =>
      s"StringSortMergeLeftOuter(${left.shape}, ${right.shape})"
    case StringSortMergeRightOuter(left, right) =>
      s"StringSortMergeRightOuter(${left.shape}, ${right.shape})"
    case StringSortMergeFullOuter(left, right) =>
      s"StringSortMergeFullOuter(${left.shape}, ${right.shape})"
    case WideFilter(child, columnOrdinal, _) => s"WideFilter$columnOrdinal(${child.shape})"
    case WideProject(child, steps, _) =>
      val computes =
        steps.exists(_.isInstanceOf[com.ewoodbury.scarlet.columnar.NarrowPipeline.Step.Compute])
      val name = if computes then "WideCompute" else "WideProject"
      s"$name(${child.shape})"
    case WideHashJoin(left, right, _, _) => s"WideHashJoin(${left.shape},${right.shape})"
    case WideBroadcastJoin(left, right, _, _) =>
      s"WideBroadcastJoin(${left.shape},${right.shape})"
    case WideHashLeftJoin(left, right, _, _) =>
      s"WideHashLeftJoin(${left.shape},${right.shape})"
    case WideBroadcastLeftJoin(left, right, _, _) =>
      s"WideBroadcastLeftJoin(${left.shape},${right.shape})"
    case WideGroup(child, _, _, _, _, _) => s"WideGroup(${child.shape})"
    case WideGroupList(child, _, _) => s"WideGroupList(${child.shape})"
    case WideSort(child, _) => s"WideSort(${child.shape})"
    case WideLimit(child, _, skip) =>
      if skip == 0 then s"WideLimit(${child.shape})" else s"WideLimit($skip,${child.shape})"
