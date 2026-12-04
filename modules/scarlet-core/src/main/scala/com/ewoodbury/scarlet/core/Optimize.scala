package com.ewoodbury.scarlet.core

/**
 * Small rewrites on [[Rel]]. A filter moves under a project when that output column is one input
 * column. A project under another project drops columns the outer project does not read. A filter
 * on a join output moves to the side that owns the column; a right-side filter stays above a left
 * join. A filter on an aggregate key moves under the group; a filter on a measure stays above.
 *
 * There is no join reorder and no cost model.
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
      simplify(input) match
        case Rel.Project(inner, spec) =>
          spec.lift(column) match
            case Some((source, _)) =>
              simplify(Rel.Project(Rel.Filter(inner, source, compare), spec))
            case None =>
              Rel.Filter(Rel.Project(inner, spec), column, compare)
        case join: Rel.Join =>
          pushedJoin(join, column, compare)
        case Rel.Aggregate(inner, keys, measures) =>
          pushedGroup(inner, keys, measures, column, compare)
        case other => Rel.Filter(other, column, compare)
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

  private def pushedJoin(join: Rel.Join, column: Int, compare: ColumnCompare): Rel =
    val Rel.Join(left, right, leftKey, rightKey, broadcast, outer) = join
    (width(left), width(right)) match
      case (Some(leftWidth), Some(rightWidth))
          if column >= 0 && column < leftWidth &&
            rightKey.ordinal >= 0 && rightKey.ordinal < rightWidth =>
        simplify(
          Rel.Join(
            Rel.Filter(left, column, compare),
            right,
            leftKey,
            rightKey,
            broadcast,
            outer,
          ),
        )
      case (Some(leftWidth), Some(rightWidth))
          if !outer && column >= leftWidth &&
            rightKey.ordinal >= 0 && rightKey.ordinal < rightWidth =>
        rightOrdinal(column - leftWidth, rightKey.ordinal, rightWidth) match
          case Some(source) =>
            simplify(
              Rel.Join(
                left,
                Rel.Filter(right, source, compare),
                leftKey,
                rightKey,
                broadcast,
                outer,
              ),
            )
          case None => Rel.Filter(join, column, compare)
      case _ => Rel.Filter(join, column, compare)

  private def pushedGroup(
      input: Rel,
      keys: Vector[Int],
      measures: Vector[Measure],
      column: Int,
      compare: ColumnCompare,
  ): Rel =
    keys.lift(column) match
      case Some(source) =>
        simplify(Rel.Aggregate(Rel.Filter(input, source, compare), keys, measures))
      case None =>
        Rel.Filter(Rel.Aggregate(input, keys, measures), column, compare)

  private def rightOrdinal(joinedIndex: Int, droppedKey: Int, rightWidth: Int): Option[Int] =
    if joinedIndex < 0 || droppedKey < 0 || droppedKey >= rightWidth then None
    else
      val source = if joinedIndex < droppedKey then joinedIndex else joinedIndex + 1
      if source >= 0 && source < rightWidth then Some(source) else None

  private def width(rel: Rel): Option[Int] = rel match
    case Rel.Scan(schema) => Some(schema.fields.size)
    case Rel.Filter(input, _, _) => width(input)
    case Rel.Project(_, spec) => Some(spec.size)
    case Rel.Compute(input, _, _) => width(input).map(_ + 1)
    case Rel.Join(left, right, _, rightKey, _, _) =>
      for
        leftWidth <- width(left)
        rightWidth <- width(right)
        if rightKey.ordinal >= 0 && rightKey.ordinal < rightWidth
      yield leftWidth + rightWidth - 1
    case Rel.Aggregate(_, keys, measures) => Some(keys.size + measures.size)
    case Rel.Sort(input, _) => width(input)
    case Rel.Limit(input, _, _) => width(input)
    case Rel.Union(left, _) => width(left)
    case Rel.Distinct(input) => width(input)
    case Rel.Intersect(left, _) => width(left)
    case Rel.Except(left, _) => width(left)
    case Rel.Window(input, _, _, calls) => width(input).map(_ + calls.size)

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
