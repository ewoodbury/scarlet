package com.ewoodbury.scarlet.core

/**
 * A typed aggregate stored as [[Rel.Aggregate]].
 *
 * The child plan is the rel source. The rel input is a placeholder, the same way a typed join
 * stores [[Rel.ElemScan]]. Wide SQL groups leave the kind unset. The row stage and the columnar
 * planner match this rel.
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

  /** A typed group. The result type follows the pair source. */
  def group[K, V](source: Plan[(K, V)]): Plan[(K, Iterable[V])] =
    plan(source, AggKind.GroupByKey)

  /** A typed count. The result type follows the key of the pair source. */
  def count[K, V](source: Plan[(K, V)]): Plan[(K, Int)] =
    plan(source, AggKind.CountByKey)

  /** `fn` is the caller's reducer. The rel stores it erased. */
  def reduce[K, V](source: Plan[(K, V)], fn: (V, V) => V): Plan[(K, V)] =
    plan(source, AggKind.ReduceByKey(fn.asInstanceOf[AnyRef]))
