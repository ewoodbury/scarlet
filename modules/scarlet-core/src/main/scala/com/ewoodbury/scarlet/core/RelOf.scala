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

  /**
   * A wide SQL tree. A typed kind, a typed join, and an element chain are not.
   *
   * Set operations and windows share this predicate so a typed child stays on its own plan.
   */
  def columnTree(rel: Rel): Boolean = rel match
    case Rel.Scan(_, _) => true
    case Rel.ElemScan(_) | Rel.FilterOpaque(_, _) => false
    case Rel.Filter(input, _, _) => columnTree(input)
    case Rel.Project(input, spec) if spec.exists(pair => Expr.opaque(pair._1)) => false
    case Rel.Project(input, _) => columnTree(input)
    case Rel.Join(left, right, _, _, _, _, JoinPlace.Wide, _) =>
      columnTree(left) && columnTree(right)
    case _: Rel.Join => false
    case Rel.Aggregate(input, _, _, None) => columnTree(input)
    case Rel.Aggregate(_, _, _, Some(_)) => false
    case Rel.Sort(input, _, None) => columnTree(input)
    case Rel.Sort(_, _, Some(_)) => false
    case Rel.Limit(input, _, _) => columnTree(input)
    case Rel.Distinct(input, None) => columnTree(input)
    case Rel.Distinct(_, Some(_)) => false
    case Rel.Union(left, right, None) => columnTree(left) && columnTree(right)
    case Rel.Union(_, _, Some(_)) => false
    case Rel.Intersect(left, right, _, None) => columnTree(left) && columnTree(right)
    case Rel.Intersect(_, _, _, Some(_)) => false
    case Rel.Except(left, right, _, None) => columnTree(left) && columnTree(right)
    case Rel.Except(_, _, _, Some(_)) => false
    case Rel.Window(input, _, _, _, _) => columnTree(input)
