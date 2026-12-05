package com.ewoodbury.scarlet.core

/**
 * Centralized authority for determining whether Plan operations require shuffle boundaries.
 *
 * This module consolidates shuffle detection logic that was previously scattered across
 * DAGScheduler, StageBuilder, and Operation modules, providing a single source of truth for wide
 * operation identification.
 */
object PlanWide {

  /**
   * Determines if a Plan operation requires a shuffle boundary (wide operation).
   *
   * Wide operations are those that require data movement across partitions, necessitating shuffle
   * operations and DAG scheduling. This function recursively traverses the plan tree to detect any
   * wide operations.
   *
   * @param plan
   *   The Plan node to check
   * @return
   *   true if the plan contains any wide operations, false otherwise
   */
  def isWide(plan: Plan[_]): Boolean = plan match {
    // Direct wide operations - all operations that require shuffle boundaries
    case _: Plan.GroupByKeyOp[_, _] | _: Plan.CountByKeyOp[_, _] | _: Plan.ReduceByKeyOp[_, _] |
        _: Plan.CountSumByKeyOp | _: Plan.CountSumByLongKeyOp | _: Plan.CountSumByStringKeyOp |
        _: Plan.CountSumByIntLongKeyOp | _: Plan.ExtremumByKeyOp | _: Plan.SortByOp[_, _] |
        _: Plan.SortByIntKeyOp | _: Plan.SortByIntValueDescOp | _: Plan.SortByLongKeyOp |
        _: Plan.SortByStringKeyOp | _: Plan.SortByLongValueDescOp |
        _: Plan.SortByStringValueDescOp | _: Plan.SortByIntLongKeyOp |
        _: Plan.SortByIntLongValueDescOp | _: Plan.JoinOp[_, _, _] |
        _: Plan.LeftOuterJoinOp[_, _, _] | _: Plan.RightOuterJoinOp[_, _, _] |
        _: Plan.FullOuterJoinOp[_, _, _] | _: Plan.CoGroupOp[_, _, _] | _: Plan.RepartitionOp[_] |
        _: Plan.CoalesceOp[_] | _: Plan.PartitionByOp[_, _] | _: Plan.DistinctOp[_] |
        _: Plan.WindowOp[_] | _: Plan.WideJoinOp | _: Plan.WideLeftJoinOp | _: Plan.WideGroupOp |
        _: Plan.WideSortOp | _: Plan.WideLimitOp =>
      true

    // Narrow operations - recurse on source(s) to check for downstream wide operations
    case Plan.MapOp(source, _) => isWide(source)
    case Plan.FilterOp(source, _) => isWide(source)
    case Plan.FlatMapOp(source, _) => isWide(source)
    case Plan.MapPartitionsOp(source, _) => isWide(source)
    case Plan.KeysOp(source) => isWide(source)
    case Plan.ValuesOp(source) => isWide(source)
    case Plan.MapValuesOp(source, _) => isWide(source)
    case Plan.MapIntKeyOp(source, _) => isWide(source)
    case Plan.FilterKeysOp(source, _) => isWide(source)
    case Plan.FilterValuesOp(source, _) => isWide(source)
    case Plan.FlatMapValuesOp(source, _) => isWide(source)
    case Plan.WideFilterOp(source, _, _) => isWide(source)
    case Plan.WideProjectOp(source, _) => isWide(source)
    case Plan.WideComputeOp(source, _, _) => isWide(source)
    case Plan.UnionOp(left, right) => isWide(left) || isWide(right)
    case Plan.IntersectOp(left, right, _) => isWide(left) || isWide(right)
    case Plan.ExceptOp(left, right, _) => isWide(left) || isWide(right)

    case Plan.RelOp(rel, _) => isWideRel(rel)

    // Base cases - sources are not wide
    case _: Plan.Source[_] => false
  }

  /**
   * A Rel join, group, sort, or limit needs a shuffle or gather, same as the corresponding
   * Plan.Wide* node. Narrow Rel nodes recurse on their input.
   */
  private def isWideRel(rel: Rel): Boolean = rel match {
    case Rel.Join(_, _, _, _, _, _) | Rel.Aggregate(_, _, _) | Rel.Sort(_, _) |
        Rel.Limit(_, _, _) | Rel.Union(_, _) | Rel.Distinct(_) | Rel.Intersect(_, _, _) |
        Rel.Except(_, _, _) | Rel.Window(_, _, _, _, _) =>
      true
    case Rel.Filter(input, _, _) => isWideRel(input)
    case Rel.Project(input, _) => isWideRel(input)
    case Rel.Compute(input, _, _) => isWideRel(input)
    case Rel.Scan(_) => false
  }

  /** True when the Rel root itself is a join, group, sort, or limit. */
  private def isDirectlyWideRel(rel: Rel): Boolean = rel match {
    case Rel.Join(_, _, _, _, _, _) | Rel.Aggregate(_, _, _) | Rel.Sort(_, _) |
        Rel.Limit(_, _, _) | Rel.Union(_, _) | Rel.Distinct(_) | Rel.Intersect(_, _, _) |
        Rel.Except(_, _, _) | Rel.Window(_, _, _, _, _) =>
      true
    case _ => false
  }

  /**
   * Determines if a Plan operation is directly a wide operation (non-recursive).
   *
   * Unlike `isWide`, this function only checks if the immediate operation requires a shuffle
   * boundary, without traversing the plan tree. Used for scenarios where only the current
   * operation's properties matter.
   *
   * @param plan
   *   The Plan node to check
   * @return
   *   true if the plan itself is a wide operation, false otherwise
   */
  def isDirectlyWide(plan: Plan[_]): Boolean = plan match {
    case _: Plan.GroupByKeyOp[_, _] | _: Plan.CountByKeyOp[_, _] | _: Plan.ReduceByKeyOp[_, _] |
        _: Plan.CountSumByKeyOp | _: Plan.CountSumByLongKeyOp | _: Plan.CountSumByStringKeyOp |
        _: Plan.CountSumByIntLongKeyOp | _: Plan.ExtremumByKeyOp | _: Plan.SortByOp[_, _] |
        _: Plan.SortByIntKeyOp | _: Plan.SortByIntValueDescOp | _: Plan.SortByLongKeyOp |
        _: Plan.SortByStringKeyOp | _: Plan.SortByLongValueDescOp |
        _: Plan.SortByStringValueDescOp | _: Plan.SortByIntLongKeyOp |
        _: Plan.SortByIntLongValueDescOp | _: Plan.JoinOp[_, _, _] |
        _: Plan.LeftOuterJoinOp[_, _, _] | _: Plan.RightOuterJoinOp[_, _, _] |
        _: Plan.FullOuterJoinOp[_, _, _] | _: Plan.CoGroupOp[_, _, _] | _: Plan.RepartitionOp[_] |
        _: Plan.CoalesceOp[_] | _: Plan.PartitionByOp[_, _] | _: Plan.DistinctOp[_] |
        _: Plan.WindowOp[_] | _: Plan.WideJoinOp | _: Plan.WideLeftJoinOp | _: Plan.WideGroupOp |
        _: Plan.WideSortOp | _: Plan.WideLimitOp =>
      true
    case Plan.RelOp(rel, _) => isDirectlyWideRel(rel)
    case _ => false
  }
}
