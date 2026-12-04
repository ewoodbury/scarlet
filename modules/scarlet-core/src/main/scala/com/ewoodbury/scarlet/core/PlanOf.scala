package com.ewoodbury.scarlet.core

/**
 * Builds a wide [[Plan]] from [[Rel]], using the original scans in left-to-right order.
 *
 * This is the inverse of [[RelOf.fromWide]] for the nodes that reader names. A scan schema that
 * disagrees with its source fails. Nothing is executed.
 */
object PlanOf:

  def sources(plan: Plan[WideRow]): Vector[Plan[WideRow]] = plan match
    case source: Plan.Source[WideRow] => Vector(source)
    case Plan.WideFilterOp(child, _, _) => sources(child)
    case Plan.WideProjectOp(child, _) => sources(child)
    case Plan.WideComputeOp(child, _, _) => sources(child)
    case Plan.WideGroupOp(child, _, _) => sources(child)
    case Plan.WideSortOp(child, _) => sources(child)
    case Plan.WideLimitOp(child, _, _) => sources(child)
    case Plan.WideJoinOp(left, right, _, _, _) => sources(left) ++ sources(right)
    case Plan.WideLeftJoinOp(left, right, _, _, _) => sources(left) ++ sources(right)
    case Plan.UnionOp(left, right) => sources(left) ++ sources(right)
    case Plan.DistinctOp(source) => sources(source)
    case Plan.IntersectOp(left, right, _) => sources(left) ++ sources(right)
    case Plan.ExceptOp(left, right, _) => sources(left) ++ sources(right)
    case Plan.WindowOp(source, _, _, _, _) => sources(source)
    case Plan.RelOp(_) => Vector.empty[Plan[WideRow]]
    case _ => throw new IllegalArgumentException("plan has no rel source")

  def fromRel(rel: Rel, sources: Vector[Plan[WideRow]]): Plan[WideRow] =
    val (plan, rest) = build(rel, sources)
    if rest.nonEmpty then throw new IllegalArgumentException("rel left unused sources")
    plan

  private def build(
      rel: Rel,
      sources: Vector[Plan[WideRow]],
  ): (Plan[WideRow], Vector[Plan[WideRow]]) = rel match
    case Rel.Scan(schema) =>
      val source = sources.headOption.getOrElse(
        throw new IllegalArgumentException("rel scan has no source"),
      )
      val fields = WideFields
        .known(source)
        .getOrElse(
          throw new IllegalArgumentException("rel scan source has no schema"),
        )
      if fields != schema.fields then
        throw new IllegalArgumentException("rel scan schema disagreed")
      (source, sources.drop(1))
    case Rel.Filter(input, column, compare) =>
      val (child, rest) = build(input, sources)
      (Plan.WideFilterOp(child, column, compare), rest)
    case Rel.Project(input, spec) =>
      val (child, rest) = build(input, sources)
      (Plan.WideProjectOp(child, spec), rest)
    case Rel.Compute(input, expr, name) =>
      val (child, rest) = build(input, sources)
      (Plan.WideComputeOp(child, expr, name), rest)
    case Rel.Aggregate(input, keys, measures) =>
      val (child, rest) = build(input, sources)
      (Plan.WideGroupOp(child, keys, measures), rest)
    case Rel.Sort(input, keys) =>
      val (child, rest) = build(input, sources)
      (Plan.WideSortOp(child, keys), rest)
    case Rel.Limit(input, count, skip) =>
      val (child, rest) = build(input, sources)
      (Plan.WideLimitOp(child, count, skip), rest)
    case Rel.Join(left, right, leftKey, rightKey, broadcast, outer) =>
      val (leftPlan, afterLeft) = build(left, sources)
      val (rightPlan, afterRight) = build(right, afterLeft)
      val joined =
        if outer then Plan.WideLeftJoinOp(leftPlan, rightPlan, leftKey, rightKey, broadcast)
        else Plan.WideJoinOp(leftPlan, rightPlan, leftKey, rightKey, broadcast)
      (joined, afterRight)
    case Rel.Union(left, right) =>
      val (leftPlan, afterLeft) = build(left, sources)
      val (rightPlan, afterRight) = build(right, afterLeft)
      (Plan.UnionOp(leftPlan, rightPlan), afterRight)
    case Rel.Distinct(input) =>
      val (child, after) = build(input, sources)
      (Plan.DistinctOp(child), after)
    case Rel.Intersect(left, right, all) =>
      val (leftPlan, afterLeft) = build(left, sources)
      val (rightPlan, afterRight) = build(right, afterLeft)
      (Plan.IntersectOp(leftPlan, rightPlan, all), afterRight)
    case Rel.Except(left, right, all) =>
      val (leftPlan, afterLeft) = build(left, sources)
      val (rightPlan, afterRight) = build(right, afterLeft)
      (Plan.ExceptOp(leftPlan, rightPlan, all), afterRight)
    case Rel.Window(input, partitions, keys, calls, frame) =>
      val (child, after) = build(input, sources)
      (Plan.WindowOp(child, partitions, keys, calls, frame), after)
