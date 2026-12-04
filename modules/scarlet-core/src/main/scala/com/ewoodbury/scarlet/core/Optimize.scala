package com.ewoodbury.scarlet.core

/**
 * Small rewrites on [[Rel]]. A filter moves under a project when that output column is one input
 * column. A project under another project drops columns the outer project does not read.
 *
 * Nothing else moves. Joins, aggregates, and nulls stay as they are.
 */
object Optimize:

  def simplify(rel: Rel): Rel = rel match
    case Rel.Filter(Rel.Project(input, spec), column, compare) =>
      spec.lift(column) match
        case Some((source, _)) =>
          simplify(Rel.Project(Rel.Filter(input, source, compare), spec))
        case None =>
          Rel.Filter(simplify(Rel.Project(input, spec)), column, compare)
    case Rel.Project(input, outer) =>
      simplify(input) match
        case Rel.Project(innerInput, inner) =>
          fuseProjects(innerInput, inner, outer) match
            case Some(fused) => simplify(fused)
            case None => Rel.Project(Rel.Project(innerInput, inner), outer)
        case other => Rel.Project(other, outer)
    case Rel.Filter(input, column, compare) =>
      Rel.Filter(simplify(input), column, compare)
    case Rel.Compute(input, expr, name) =>
      Rel.Compute(simplify(input), expr, name)
    case Rel.Aggregate(input, keys, measures) =>
      Rel.Aggregate(simplify(input), keys, measures)
    case Rel.Sort(input, keys) =>
      Rel.Sort(simplify(input), keys)
    case Rel.Limit(input, count, skip) =>
      Rel.Limit(simplify(input), count, skip)
    case Rel.Join(left, right, leftKey, rightKey, broadcast, outer) =>
      Rel.Join(simplify(left), simplify(right), leftKey, rightKey, broadcast, outer)
    case Rel.Union(left, right) =>
      Rel.Union(simplify(left), simplify(right))
    case Rel.Distinct(input) =>
      Rel.Distinct(simplify(input))
    case Rel.Intersect(left, right) =>
      Rel.Intersect(simplify(left), simplify(right))
    case Rel.Except(left, right) =>
      Rel.Except(simplify(left), simplify(right))
    case Rel.Window(input, partitions, keys, calls) =>
      Rel.Window(simplify(input), partitions, keys, calls)
    case scan: Rel.Scan => scan

  private def fuseProjects(
      input: Rel,
      inner: Vector[(Int, String)],
      outer: Vector[(Int, String)],
  ): Option[Rel] =
    val inRange = outer.forall((ordinal, _) => ordinal >= 0 && ordinal < inner.size)
    val needed = outer.map((ordinal, _) => ordinal).distinct.sorted
    if !inRange || needed.size >= inner.size then None
    else
      val remap = needed.zipWithIndex.toMap
      val newInner = needed.flatMap(inner.lift)
      val newOuter = outer.map((ordinal, name) => (remap(ordinal), name))
      Some(Rel.Project(Rel.Project(input, newInner), newOuter))
