package com.ewoodbury.scarlet.execution

import PhysicalOp.*

/**
 * Shape string of a [[PhysicalOp]]. Kept beside the enum so [[PhysicalOp]] stays under the
 * 1200-line cap.
 */
private[execution] object PhysicalOpShape:

  def of(op: PhysicalOp): String = op match
    // The case name and the two children, with a space after the comma. Wide hash and broadcast
    // joins omit that space, so they stay below.
    case _: Union | _: WideIntersect | _: WideExcept | _: IntLongHashJoin |
        _: IntLongHashLeftOuter | _: IntLongHashRightOuter | _: IntLongHashFullOuter |
        _: IntLongBroadcastJoin | _: IntLongBroadcastLeftOuter | _: IntLongBroadcastRightOuter |
        _: IntLongBroadcastFullOuter | _: IntLongSortMergeJoin | _: IntLongSortMergeLeftOuter |
        _: IntLongSortMergeRightOuter | _: IntLongSortMergeFullOuter | _: HashJoin |
        _: LongHashJoin | _: LongBroadcastJoin | _: LongSortMergeJoin | _: StringHashJoin |
        _: StringBroadcastJoin | _: StringSortMergeJoin | _: SortMergeJoin |
        _: SortMergeLeftOuter | _: SortMergeRightOuter | _: SortMergeFullOuter | _: HashLeftOuter |
        _: HashRightOuter | _: BroadcastJoin | _: BroadcastLeftOuter | _: BroadcastRightOuter |
        _: HashFullOuter | _: BroadcastFullOuter | _: LongHashLeftOuter | _: LongHashRightOuter |
        _: LongHashFullOuter | _: LongBroadcastLeftOuter | _: LongBroadcastRightOuter |
        _: LongBroadcastFullOuter | _: LongSortMergeLeftOuter | _: LongSortMergeRightOuter |
        _: LongSortMergeFullOuter | _: StringHashLeftOuter | _: StringHashRightOuter |
        _: StringHashFullOuter | _: StringBroadcastLeftOuter | _: StringBroadcastRightOuter |
        _: StringBroadcastFullOuter | _: StringSortMergeLeftOuter | _: StringSortMergeRightOuter |
        _: StringSortMergeFullOuter =>
      op.children match
        case left :: right :: Nil =>
          s"${op.productPrefix}(${left.shape}, ${right.shape})"
        case _ =>
          throw new IllegalStateException("pair shape expected two children")
    case Scan(_, _) => "Scan"
    case Filter(child, slot) => s"${slot.label}(${child.shape})"
    case Project(child) => s"Project(${child.shape})"
    case Pipeline(child, steps) => s"Pipeline${steps.size}(${child.shape})"
    case WideDistinct(child) => s"WideDistinct(${child.shape})"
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
    case JoinProbeSum(left, right, measure) =>
      val side = measure match
        case PhysicalOp.ProbeMeasure.Left => "Left"
        case PhysicalOp.ProbeMeasure.Right => "Right"
      s"JoinProbeSum$side(${left.shape}, ${right.shape})"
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
