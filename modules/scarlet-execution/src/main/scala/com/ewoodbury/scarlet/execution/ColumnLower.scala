package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.{ColumnField, GroupShape, JoinKey, Measure, SortKey}

/**
 * Builds the existing wide physical nodes from a [[ColumnOp]].
 *
 * The scan is the physical source the caller already lowered. Filter, project, compute, limit, and
 * a one-key or two-key sort wrap that scan. [[lowerJoin]] rebuilds the wide join the planner
 * chooses, including the broadcast decision. [[lowerGroup]] rebuilds [[PhysicalOp.WideGroup]] or
 * [[PhysicalOp.WideGroupList]] from the same [[GroupShape]] rules. A longer sort stays out.
 * Nothing here replaces the default planner.
 */
object ColumnLower:

  def lower(op: ColumnOp, scan: PhysicalOp): Option[PhysicalOp] = op match
    case ColumnOp.Scan(_) => Some(scan)
    case ColumnOp.Filter(input, column, compare) =>
      lower(input, scan).map(child => PhysicalOp.WideFilter(child, column, compare))
    case ColumnOp.Project(input, spec) =>
      lower(input, scan).map(child => PhysicalOp.WideProject(child, spec))
    case ColumnOp.Compute(input, expr, name) =>
      lower(input, scan).map(child => PhysicalOp.WideCompute(child, expr, name))
    case ColumnOp.Limit(input, count, skip) =>
      lower(input, scan).map(child => PhysicalOp.WideLimit(child, count, skip))
    case ColumnOp.Sort(input, Vector(SortKey(ordinal, descending))) =>
      lower(input, scan).map(child => PhysicalOp.WideSort(child, ordinal, descending, None))
    case ColumnOp.Sort(
          input,
          Vector(SortKey(ordinal, descending), SortKey(second, secondDescending)),
        ) =>
      lower(input, scan).map { child =>
        PhysicalOp.WideSort(child, ordinal, descending, Some(second), secondDescending)
      }
    case ColumnOp.Join(_, _, _, _, _, _) | ColumnOp.Aggregate(_, _, _) | ColumnOp.Sort(_, _) =>
      None

  /** The wide join node [[WideLowering]] would build for these already-lowered children. */
  def lowerJoin(
      left: PhysicalOp,
      right: PhysicalOp,
      leftKey: JoinKey,
      rightKey: JoinKey,
      broadcast: Option[Boolean],
      outer: Boolean,
  ): PhysicalOp =
    val useBroadcast = broadcast.getOrElse(JoinCost.preferBroadcast(right))
    if outer && useBroadcast then
      PhysicalOp.WideBroadcastLeftJoin(left, right, leftKey.ordinal, rightKey.ordinal)
    else if outer then PhysicalOp.WideHashLeftJoin(left, right, leftKey.ordinal, rightKey.ordinal)
    else if useBroadcast then
      PhysicalOp.WideBroadcastJoin(left, right, leftKey.ordinal, rightKey.ordinal)
    else PhysicalOp.WideHashJoin(left, right, leftKey.ordinal, rightKey.ordinal)

  /** The wide group node [[WideLowering]] would build for this already-lowered child. */
  def lowerGroup(
      child: PhysicalOp,
      fields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
  ): Option[PhysicalOp] =
    GroupShape.kernel(fields, keys, measures) match
      case Some(shape) =>
        Some(
          PhysicalOp.WideGroup(
            child,
            shape.key,
            shape.measure,
            shape.key2,
            shape.distinct,
            shape.textMin,
            shape.sum2,
          ),
        )
      case None if GroupShape.output(fields, keys, measures).isDefined =>
        Some(PhysicalOp.WideGroupList(child, keys, measures))
      case None => None
