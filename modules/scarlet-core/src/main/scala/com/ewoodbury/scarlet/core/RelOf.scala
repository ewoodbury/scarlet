package com.ewoodbury.scarlet.core

/**
 * Reads a wide [[Plan]] as [[Rel]]. A typed plan, and any wide node this reader does not name,
 * returns [[None]]. Nothing is rewritten and nothing is executed.
 */
object RelOf:

  def fromWide(plan: Plan[WideRow]): Option[Rel] = plan match
    case Plan.RelOp(rel, _) => Some(rel)
    case Plan.Source(_, _) =>
      WideFields.known(plan).map(fields => Rel.Scan(Schema(fields)))
    case Plan.WideFilterOp(source, ordinal, compare) =>
      fromWide(source).map(input => Rel.Filter(input, column = ordinal, compare))
    case Plan.WideProjectOp(source, spec) =>
      fromWide(source).map(input => Rel.Project(input, spec))
    case Plan.WideComputeOp(source, expr, name) =>
      fromWide(source).map(input => Rel.Compute(input, expr, name))
    case Plan.WideJoinOp(left, right, leftKey, rightKey, broadcast) =>
      joined(left, right, leftKey, rightKey, broadcast, outer = false)
    case Plan.WideLeftJoinOp(left, right, leftKey, rightKey, broadcast) =>
      joined(left, right, leftKey, rightKey, broadcast, outer = true)
    case Plan.WideGroupOp(source, keys, measures) =>
      fromWide(source).map(input => Rel.Aggregate(input, keys, measures))
    case Plan.WideSortOp(source, keys) =>
      fromWide(source).map(input => Rel.Sort(input, keys))
    case Plan.WideLimitOp(source, count, skip) =>
      fromWide(source).map(input => Rel.Limit(input, count, skip))
    case Plan.UnionOp(left, right) =>
      (fromWide(left), fromWide(right)) match
        case (Some(leftRel), Some(rightRel)) => Some(Rel.Union(leftRel, rightRel))
        case _ => None
    case Plan.DistinctOp(source) =>
      fromWide(source).map(input => Rel.Distinct(input))
    case Plan.IntersectOp(left, right, all) =>
      (fromWide(left), fromWide(right)) match
        case (Some(leftRel), Some(rightRel)) => Some(Rel.Intersect(leftRel, rightRel, all))
        case _ => None
    case Plan.ExceptOp(left, right, all) =>
      (fromWide(left), fromWide(right)) match
        case (Some(leftRel), Some(rightRel)) => Some(Rel.Except(leftRel, rightRel, all))
        case _ => None
    case Plan.WindowOp(source, partitions, keys, calls, frame) =>
      fromWide(source).map(input => Rel.Window(input, partitions, keys, calls, frame))
    case _ => None

  private def joined(
      left: Plan[WideRow],
      right: Plan[WideRow],
      leftKey: JoinKey,
      rightKey: JoinKey,
      broadcast: Option[Boolean],
      outer: Boolean,
  ): Option[Rel] = (fromWide(left), fromWide(right)) match
    case (Some(leftRel), Some(rightRel)) =>
      Some(Rel.Join(leftRel, rightRel, leftKey, rightKey, broadcast, outer))
    case _ => None
