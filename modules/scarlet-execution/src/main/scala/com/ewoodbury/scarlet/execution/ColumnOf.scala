package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.*

/** Reads one [[Rel]] as [[ColumnOp]]. Nothing is executed. */
object ColumnOf:

  def fromRel(rel: Rel): ColumnOp = rel match
    case Rel.Scan(schema, _) => ColumnOp.Scan(schema)
    case Rel.Filter(input, column, compare) =>
      ColumnOp.Filter(fromRel(input), column, compare)
    case Rel.Project(input, spec) => ColumnOp.Project(fromRel(input), spec)
    case Rel.Compute(input, expr, name) => ColumnOp.Compute(fromRel(input), expr, name)
    case Rel.Join(left, right, leftKey, rightKey, broadcast, outer) =>
      ColumnOp.Join(fromRel(left), fromRel(right), leftKey, rightKey, broadcast, outer)
    case Rel.Aggregate(input, keys, measures) =>
      ColumnOp.Aggregate(fromRel(input), keys, measures)
    case Rel.Sort(input, keys) => ColumnOp.Sort(fromRel(input), keys)
    case Rel.Limit(input, count, skip) => ColumnOp.Limit(fromRel(input), count, skip)
    case Rel.Union(_, _) =>
      throw new IllegalArgumentException("union is not a ColumnOp")
    case Rel.Distinct(_) =>
      throw new IllegalArgumentException("distinct is not a ColumnOp")
    case Rel.Intersect(_, _, _) =>
      throw new IllegalArgumentException("intersect is not a ColumnOp")
    case Rel.Except(_, _, _) =>
      throw new IllegalArgumentException("except is not a ColumnOp")
    case Rel.Window(_, _, _, _, _) =>
      throw new IllegalArgumentException("window is not a ColumnOp")
