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
