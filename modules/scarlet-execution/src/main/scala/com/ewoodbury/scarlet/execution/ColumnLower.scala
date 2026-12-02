package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.SortKey

/**
 * Builds the existing wide physical nodes from a [[ColumnOp]].
 *
 * The scan is the physical source the caller already lowered. Filter, project, compute, limit, and
 * a one-key or two-key sort wrap that scan. A longer sort, a join, and an aggregate stay out.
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
