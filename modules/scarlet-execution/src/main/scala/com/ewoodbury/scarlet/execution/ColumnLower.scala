package com.ewoodbury.scarlet.execution

/**
 * Builds the existing wide physical nodes from a [[ColumnOp]].
 *
 * The scan is the physical source the caller already lowered. Filter, project, compute, and limit
 * wrap that scan. Join, aggregate, and sort stay out of this step. Nothing here replaces the
 * default planner.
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
    case ColumnOp.Join(_, _, _, _, _, _) | ColumnOp.Aggregate(_, _, _) | ColumnOp.Sort(_, _) =>
      None
