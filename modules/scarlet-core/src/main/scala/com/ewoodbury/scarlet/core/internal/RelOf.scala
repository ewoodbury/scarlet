package com.ewoodbury.scarlet.core.internal

import com.ewoodbury.scarlet.core.Row

/**
 * Reads a wide [[Plan]] as [[Rel]]. A typed plan, and any wide node this reader does not name,
 * returns [[None]]. Nothing is rewritten and nothing is executed.
 */
private[scarlet] object RelOf:

  def fromWide(plan: Plan[Row]): Option[Rel] = plan match
    case Plan.RelOp(rel, _) => Some(rel)
    case Plan.TableScan(source) =>
      Some(Rel.Scan(Schema(source.schema), source.estimatedRows))
    case Plan.Source(_, _) =>
      WideFields.known(plan).map(fields => Rel.Scan(Schema(fields)))
    case _ => None

  /**
   * A wide SQL tree. A typed kind, a typed join, and an element chain are not.
   *
   * Set operations and windows share this predicate so a typed child stays on its own plan.
   */
  def columnTree(rel: Rel): Boolean = rel match
    case Rel.Scan(_, _) => true
    case Rel.ElemScan(_) | Rel.FilterOpaque(_, _, _) => false
    case Rel.Filter(input, _, _) => columnTree(input)
    case Rel.Project(_, _, Some(_)) => false
    case Rel.Project(input, spec, None) if spec.exists(pair => Expr.opaque(pair._1)) => false
    case Rel.Project(input, _, None) => columnTree(input)
    case Rel.Join(left, right, _, _, _, _, JoinPlace.Wide, _) =>
      columnTree(left) && columnTree(right)
    case _: Rel.Join => false
    case Rel.Aggregate(input, _, _, None) => columnTree(input)
    case Rel.Aggregate(_, _, _, Some(_)) => false
    case Rel.Sort(input, _, None) => columnTree(input)
    case Rel.Sort(_, _, Some(_)) => false
    case Rel.Limit(input, _, _) => columnTree(input)
    case Rel.Distinct(input) => columnTree(input)
    case Rel.Union(left, right) => columnTree(left) && columnTree(right)
    case Rel.Intersect(left, right, _) => columnTree(left) && columnTree(right)
    case Rel.Except(left, right, _) => columnTree(left) && columnTree(right)
    case Rel.Window(input, _, _, _, _) => columnTree(input)
    case Rel.Unnest(input, _, _, _) => columnTree(input)
