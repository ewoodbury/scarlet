package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.internal.{ColumnCompare, CompareOp, Rel}

/**
 * Advisory row-count estimates per logical plan node. Nothing here changes a result: the estimates
 * only inform later planning work (405). A scan reads its stored estimate (`Rel.Scan.rows`, fed by
 * `TableSource.estimatedRows` or the exact length of an in-memory wide source) and is [[Unknown]]
 * when the scan does not know. A filter applies a selectivity default by compare kind — equality
 * one in twenty, a range one in three, anything else one in ten — and a conjunction of filters
 * multiplies, since each filter node sees the previous estimate. A group keeps a tenth of its
 * input. A join keeps the larger side, the usual key-uniqueness guess when no key statistics are
 * available.
 */
private[execution] object Cardinality:

  /** No estimate is available for this node. */
  val Unknown: Long = -1L

  private val Equality: Double = 0.05
  private val Range: Double = 1.0 / 3.0
  private val Other: Double = 0.1
  private val GroupFraction: Double = 0.1

  def estimate(rel: Rel): Long = rel match
    case Rel.Scan(_, rows) => rows.getOrElse(Unknown)
    case Rel.ElemScan(rows) => rows.getOrElse(Unknown)
    case Rel.Filter(input, _, compare) => scaled(estimate(input), selectivity(compare))
    case Rel.FilterOpaque(input, _, _) => scaled(estimate(input), Other)
    case Rel.Project(input, _, _) => estimate(input)
    case Rel.Limit(input, count, _) =>
      val childEstimate = estimate(input)
      if childEstimate == Unknown then count.toLong else math.min(childEstimate, count.toLong)
    case Rel.Aggregate(input, _, _, _) => scaled(estimate(input), GroupFraction)
    case Rel.Join(left, right, _, _, _, _, _, _) => joined(estimate(left), estimate(right))
    case Rel.Union(left, right) =>
      val (leftEstimate, rightEstimate) = (estimate(left), estimate(right))
      if leftEstimate == Unknown || rightEstimate == Unknown then Unknown
      else
        val sum = leftEstimate + rightEstimate
        if sum < 0L then Long.MaxValue else sum
    case Rel.Distinct(input) => scaled(estimate(input), 0.5)
    case Rel.Intersect(left, right, _) =>
      val (leftEstimate, rightEstimate) = (estimate(left), estimate(right))
      if leftEstimate == Unknown then rightEstimate
      else if rightEstimate == Unknown then leftEstimate
      else math.min(leftEstimate, rightEstimate)
    case Rel.Except(left, _, _) => estimate(left)
    case Rel.Window(input, _, _, _, _) => estimate(input)
    // The number of elements is not known before the lists are read.
    case _: Rel.Unnest => Unknown
    case Rel.Sort(input, _, _) => estimate(input)

  private def selectivity(compare: ColumnCompare): Double = compare.op match
    case CompareOp.Eq => Equality
    case CompareOp.Gt | CompareOp.Ge | CompareOp.Lt | CompareOp.Le => Range
    case _ => Other

  private def scaled(input: Long, fraction: Double): Long =
    if input == Unknown then Unknown else math.max(1L, math.round(input * fraction))

  private def joined(left: Long, right: Long): Long =
    if left == Unknown || right == Unknown then Unknown else math.max(left, right)
