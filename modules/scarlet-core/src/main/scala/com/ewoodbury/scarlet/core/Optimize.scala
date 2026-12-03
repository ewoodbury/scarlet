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
    case Rel.Project(Rel.Project(input, inner), outer) =>
      val fused = fuseProjects(simplify(input), inner, outer)
      if fused == rel then rel else simplify(fused)
    case Rel.Filter(input, column, compare) =>
      Rel.Filter(simplify(input), column, compare)
    case Rel.Project(input, spec) =>
      Rel.Project(simplify(input), spec)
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
    case scan: Rel.Scan => scan

  private def fuseProjects(
      input: Rel,
      inner: Vector[(Int, String)],
      outer: Vector[(Int, String)],
  ): Rel =
    val inRange = outer.forall((ordinal, _) => ordinal >= 0 && ordinal < inner.size)
    if !inRange then Rel.Project(Rel.Project(input, inner), outer)
    else
      val needed = outer.map((ordinal, _) => ordinal).distinct.sorted
      val remap = needed.zipWithIndex.toMap
      val newInner = needed.flatMap(inner.lift)
      val newOuter = outer.map((ordinal, name) => (remap(ordinal), name))
      Rel.Project(Rel.Project(input, newInner), newOuter)
