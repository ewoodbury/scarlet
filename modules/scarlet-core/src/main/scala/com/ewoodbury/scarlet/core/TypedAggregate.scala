package com.ewoodbury.scarlet.core

/**
 * A typed aggregate stored as [[Rel.Aggregate]].
 *
 * The child plan is the rel source. The rel input is a placeholder, the same way a typed join
 * stores [[Rel.ElemScan]]. Wide SQL groups leave the kind unset. [[opened]] turns that rel into
 * the plan node the row stage and the columnar planner already match. It rewrites only the root. A
 * matcher that looks at a child opens that child. The public plan stays the rel.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.AsInstanceOf",
    "org.wartremover.warts.Any",
  ),
)
private[scarlet] object TypedAggregate:

  def plan[A](source: Plan[?], kind: AggKind): Plan[A] =
    Plan.RelOp(
      Rel.Aggregate(Rel.ElemScan(), Vector.empty, Vector.empty, Some(kind)),
      Vector(source),
    )

  /** `fn` is the caller's reducer. The rel stores it erased. */
  def reduce[A, V](source: Plan[?], fn: (V, V) => V): Plan[A] =
    plan(source, AggKind.ReduceByKey(fn.asInstanceOf[AnyRef]))

  /**
   * The old plan node when `plan` is a typed aggregate. Any other node is returned as it is,
   * children included. Calling this again on the result changes nothing.
   */
  def opened[A](plan: Plan[A]): Plan[A] = plan match
    case Plan.RelOp(Rel.Aggregate(_, _, _, Some(kind)), Vector(source)) =>
      aggregate(kind, source).asInstanceOf[Plan[A]]
    case other => other

  /** The plan node the row stage and the columnar planner already match. */
  private def aggregate(kind: AggKind, source: Plan[?]): Plan[?] = kind match
    case AggKind.GroupByKey => Plan.GroupByKeyOp(source.asInstanceOf[Plan[(Any, Any)]])
    case AggKind.CountByKey => Plan.CountByKeyOp(source.asInstanceOf[Plan[(Any, Any)]])
    case AggKind.CountSumInt => Plan.CountSumByKeyOp(source.asInstanceOf[Plan[(Int, Int)]])
    case AggKind.CountSumLong =>
      Plan.CountSumByLongKeyOp(source.asInstanceOf[Plan[(Long, Long)]])
    case AggKind.CountSumString =>
      Plan.CountSumByStringKeyOp(source.asInstanceOf[Plan[(String, Int)]])
    case AggKind.CountSumIntLong =>
      Plan.CountSumByIntLongKeyOp(source.asInstanceOf[Plan[(Int, Long)]])
    case AggKind.Extremum(minimum) =>
      Plan.ExtremumByKeyOp(source.asInstanceOf[Plan[(Int, Int)]], minimum)
    case AggKind.ReduceByKey(fn) =>
      Plan.ReduceByKeyOp(
        source.asInstanceOf[Plan[(Any, Any)]],
        fn.asInstanceOf[(Any, Any) => Any],
      )
