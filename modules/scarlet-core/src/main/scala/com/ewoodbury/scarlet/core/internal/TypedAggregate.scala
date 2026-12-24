package com.ewoodbury.scarlet.core.internal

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

  /**
   * A typed count: the group SQL writes for `count(*)` — the key column as the group key, the
   * classic count bundle `Sum`, `Min`, `Max` over that key as the measure SQL writes for
   * `count(*)`, and the kind unset. The result type follows the key of the pair source.
   */
  def count[K, V](source: Plan[(K, V)]): Plan[(K, Int)] =
    Plan.RelOp(
      Rel.Aggregate(
        Rel.ElemScan(),
        Vector(0),
        Vector(Measure.Sum(0), Measure.Min(0), Measure.Max(0)),
        None,
      ),
      Vector(source),
    )

  /**
   * A typed min or max: the group SQL writes for a grouped min or max — the key column as the
   * group key, one [[Measure.Min]] or [[Measure.Max]] over the value column, and the kind unset.
   * The result type follows the pair source.
   */
  def extremum(source: Plan[(Int, Int)], minimum: Boolean): Plan[(Int, Int)] =
    Plan.RelOp(
      Rel.Aggregate(
        Rel.ElemScan(),
        Vector(0),
        Vector(if minimum then Measure.Min(1) else Measure.Max(1)),
        None,
      ),
      Vector(source),
    )

  /**
   * A typed count-sum: the group SQL writes for `count(*), sum(v)` — the key column as the group
   * key, the classic `Sum`, `Min`, `Max` bundle over the value column the sum asks for, and the
   * kind unset. The result is the key, the `Int` count, and the `Long` sum of the pair source.
   */
  def countSum[K, V](source: Plan[(K, V)]): Plan[(K, Int, Long)] =
    Plan.RelOp(
      Rel.Aggregate(
        Rel.ElemScan(),
        Vector(0),
        Vector(Measure.Sum(1), Measure.Min(1), Measure.Max(1)),
        None,
      ),
      Vector(source),
    )

  /** `fn` is the caller's reducer. The rel stores it erased. */
  def reduce[K, V](source: Plan[(K, V)], fn: (V, V) => V): Plan[(K, V)] =
    plan(source, AggKind.ReduceByKey(fn.asInstanceOf[AnyRef]))
