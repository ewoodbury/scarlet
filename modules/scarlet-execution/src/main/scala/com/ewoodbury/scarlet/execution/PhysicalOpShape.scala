package com.ewoodbury.scarlet.execution

import PhysicalOp.*

/**
 * Shape string of a [[PhysicalOp]]. Kept beside the enum so [[PhysicalOp]] stays under the
 * 1200-line cap.
 */
private[execution] object PhysicalOpShape:

  def of(op: PhysicalOp): String = op match
    // The case name and the children, joined by a comma. Wide joins omit the space after it.
    // A typed join prints the kernel name, so pins stay `HashJoin(...)`.
    case TypedJoin(left, right, choice, _) =>
      s"${choice.tag}(${left.shape}, ${right.shape})"
    case _: Union | _: WideIntersect | _: WideExcept =>
      render(op, 2, ", ", "pair shape expected two children")
    case Scan(_, _) => "Scan"
    case Filter(child, slot) => s"${slot.label}(${child.shape})"
    case Pipeline(child, steps) => s"Pipeline${steps.size}(${child.shape})"
    case _: Project | _: WideDistinct | _: WideWindow | _: Dedupe | _: Exchange | _: MapValue |
        _: IntLongMapValue | _: MapKey | _: SortByIntKey | _: SortByIntValueDesc |
        _: SortByLongKey | _: SortByStringKey | _: SortByLongValueDesc | _: SortByStringValueDesc |
        _: HashAggregate | _: LongHashAggregate | _: StringHashAggregate | _: GroupByKey |
        _: GroupedDecode | _: CountByKey | _: CountSum | _: LongCountSum | _: StringCountSum |
        _: IntLongHashAggregate | _: IntLongCountSum | _: SortByIntLongKey |
        _: SortByIntLongValueDesc | _: WideGroup | _: WideGroupList | _: WideSort =>
      render(op, 1, ", ", "unary shape expected one child")
    case Column(child, columnOrdinal) =>
      val label = columnOrdinal match
        case 0 => "Key"
        case 1 => "Value"
        case other => s"Column$other"
      s"$label(${child.shape})"
    case IntExtremum(child, minimum) =>
      val which = if (minimum) then "min" else "max"
      s"IntExtremum(${child.shape},$which)"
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
    case _: WideHashJoin | _: WideBroadcastJoin | _: WideHashLeftJoin | _: WideBroadcastLeftJoin =>
      render(op, 2, ",", "wide join shape expected two children")
    case WideLimit(child, _, skip) =>
      if skip == 0 then s"WideLimit(${child.shape})" else s"WideLimit($skip,${child.shape})"

  /** Case name and exactly `n` children. The separator is part of the pinned shape string. */
  private def render(op: PhysicalOp, n: Int, sep: String, why: String): String =
    val kids = op.children
    if kids.lengthCompare(n) != 0 then throw new IllegalStateException(why)
    s"${op.productPrefix}(${kids.map(_.shape).mkString(sep)})"
