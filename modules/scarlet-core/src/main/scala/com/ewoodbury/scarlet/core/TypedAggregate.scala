package com.ewoodbury.scarlet.core

/**
 * A typed aggregate stored as [[Rel.Aggregate]].
 *
 * The child plan is the rel source. The rel input is a placeholder, the same way a typed join
 * stores [[Rel.ElemScan]]. Wide SQL groups leave the kind unset. [[expand]] is the bridge the row
 * stage and the columnar planner already match: a typed rel becomes the plan node those arms name,
 * and every other node stays. The public plan stays the rel.
 *
 * A rebuilt ancestor is erased. [[Plan]] is invariant, so a changed child cannot be copied back at
 * the parent's static type. The closure on that ancestor is the same function. Callers cast it at
 * the erasure boundary they already have.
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

  def expand[A](plan: Plan[A]): Plan[A] =
    walk(plan).asInstanceOf[Plan[A]]

  private def walk(plan: Plan[?]): Plan[?] = plan match
    case Plan.RelOp(Rel.Aggregate(_, _, _, Some(kind)), Vector(source)) =>
      aggregate(kind, walk(source))
    case op @ Plan.RelOp(rel, sources) =>
      val next = sources.map(walk)
      if same(sources, next) then op else Plan.RelOp(rel, next)
    case op: Plan.Source[?] => op
    case op @ Plan.MapOp(source, f) =>
      along(
        op,
        source,
        child => Plan.MapOp(child.asInstanceOf[Plan[Any]], f.asInstanceOf[Any => Any]),
      )
    case op @ Plan.FilterOp(source, p) =>
      along(
        op,
        source,
        child => Plan.FilterOp(child.asInstanceOf[Plan[Any]], p.asInstanceOf[Any => Boolean]),
      )
    case op @ Plan.FlatMapOp(source, f) =>
      along(
        op,
        source,
        child =>
          Plan.FlatMapOp(
            child.asInstanceOf[Plan[Any]],
            f.asInstanceOf[Any => IterableOnce[Any]],
          ),
      )
    case op @ Plan.DistinctOp(source) =>
      along(op, source, child => Plan.DistinctOp(child.asInstanceOf[Plan[Any]]))
    case op @ Plan.UnionOp(left, right) =>
      across(
        op,
        left,
        right,
        (l, r) => Plan.UnionOp(l.asInstanceOf[Plan[Any]], r.asInstanceOf[Plan[Any]]),
      )
    case op @ Plan.IntersectOp(left, right, all) =>
      across(
        op,
        left,
        right,
        (l, r) => Plan.IntersectOp(l.asInstanceOf[Plan[Any]], r.asInstanceOf[Plan[Any]], all),
      )
    case op @ Plan.ExceptOp(left, right, all) =>
      across(
        op,
        left,
        right,
        (l, r) => Plan.ExceptOp(l.asInstanceOf[Plan[Any]], r.asInstanceOf[Plan[Any]], all),
      )
    case op @ Plan.WindowOp(source, partitions, keys, calls, frame) =>
      along(
        op,
        source,
        child => Plan.WindowOp(child.asInstanceOf[Plan[Any]], partitions, keys, calls, frame),
      )
    case op @ Plan.KeysOp(source) =>
      along(op, source, child => Plan.KeysOp(child.asInstanceOf[Plan[(Any, Any)]]))
    case op @ Plan.ValuesOp(source) =>
      along(op, source, child => Plan.ValuesOp(child.asInstanceOf[Plan[(Any, Any)]]))
    case op @ Plan.MapValuesOp(source, mapFunction) =>
      along(
        op,
        source,
        child =>
          Plan.MapValuesOp(
            child.asInstanceOf[Plan[(Any, Any)]],
            mapFunction.asInstanceOf[Any => Any],
          ),
      )
    case op @ Plan.MapIntKeyOp(source, mapFunction) =>
      along(
        op,
        source,
        child => Plan.MapIntKeyOp(child.asInstanceOf[Plan[(Int, Int)]], mapFunction),
      )
    case op @ Plan.FilterKeysOp(source, predicateFunction) =>
      along(
        op,
        source,
        child =>
          Plan.FilterKeysOp(
            child.asInstanceOf[Plan[(Any, Any)]],
            predicateFunction.asInstanceOf[Any => Boolean],
          ),
      )
    case op @ Plan.FilterValuesOp(source, predicateFunction) =>
      along(
        op,
        source,
        child =>
          Plan.FilterValuesOp(
            child.asInstanceOf[Plan[(Any, Any)]],
            predicateFunction.asInstanceOf[Any => Boolean],
          ),
      )
    case op @ Plan.FlatMapValuesOp(source, flatMapFunction) =>
      along(
        op,
        source,
        child =>
          Plan.FlatMapValuesOp(
            child.asInstanceOf[Plan[(Any, Any)]],
            flatMapFunction.asInstanceOf[Any => IterableOnce[Any]],
          ),
      )
    case op @ Plan.GroupByKeyOp(source) =>
      along(op, source, child => Plan.GroupByKeyOp(child.asInstanceOf[Plan[(Any, Any)]]))
    case op @ Plan.CountByKeyOp(source) =>
      along(op, source, child => Plan.CountByKeyOp(child.asInstanceOf[Plan[(Any, Any)]]))
    case op @ Plan.CountSumByKeyOp(source) =>
      along(op, source, child => Plan.CountSumByKeyOp(child.asInstanceOf[Plan[(Int, Int)]]))
    case op @ Plan.CountSumByLongKeyOp(source) =>
      along(op, source, child => Plan.CountSumByLongKeyOp(child.asInstanceOf[Plan[(Long, Long)]]))
    case op @ Plan.CountSumByStringKeyOp(source) =>
      along(
        op,
        source,
        child => Plan.CountSumByStringKeyOp(child.asInstanceOf[Plan[(String, Int)]]),
      )
    case op @ Plan.CountSumByIntLongKeyOp(source) =>
      along(
        op,
        source,
        child => Plan.CountSumByIntLongKeyOp(child.asInstanceOf[Plan[(Int, Long)]]),
      )
    case op @ Plan.ReduceByKeyOp(source, reduceFunc) =>
      along(
        op,
        source,
        child =>
          Plan.ReduceByKeyOp(
            child.asInstanceOf[Plan[(Any, Any)]],
            reduceFunc.asInstanceOf[(Any, Any) => Any],
          ),
      )
    case op @ Plan.SortByOp(source, keyFunc, ordering) =>
      along(
        op,
        source,
        child =>
          Plan.SortByOp(
            child.asInstanceOf[Plan[Any]],
            keyFunc.asInstanceOf[Any => Any],
            ordering.asInstanceOf[Ordering[Any]],
          ),
      )
    case op @ Plan.SortByIntKeyOp(source) =>
      along(op, source, child => Plan.SortByIntKeyOp(child.asInstanceOf[Plan[(Int, Int)]]))
    case op @ Plan.SortByIntValueDescOp(source) =>
      along(op, source, child => Plan.SortByIntValueDescOp(child.asInstanceOf[Plan[(Int, Int)]]))
    case op @ Plan.SortByLongKeyOp(source) =>
      along(op, source, child => Plan.SortByLongKeyOp(child.asInstanceOf[Plan[(Long, Long)]]))
    case op @ Plan.SortByStringKeyOp(source) =>
      along(op, source, child => Plan.SortByStringKeyOp(child.asInstanceOf[Plan[(String, Int)]]))
    case op @ Plan.SortByLongValueDescOp(source) =>
      along(
        op,
        source,
        child => Plan.SortByLongValueDescOp(child.asInstanceOf[Plan[(Long, Long)]]),
      )
    case op @ Plan.SortByStringValueDescOp(source) =>
      along(
        op,
        source,
        child => Plan.SortByStringValueDescOp(child.asInstanceOf[Plan[(String, Int)]]),
      )
    case op @ Plan.SortByIntLongKeyOp(source) =>
      along(op, source, child => Plan.SortByIntLongKeyOp(child.asInstanceOf[Plan[(Int, Long)]]))
    case op @ Plan.SortByIntLongValueDescOp(source) =>
      along(
        op,
        source,
        child => Plan.SortByIntLongValueDescOp(child.asInstanceOf[Plan[(Int, Long)]]),
      )
    case op @ Plan.JoinOp(left, right, joinStrategy) =>
      across(
        op,
        left,
        right,
        (l, r) =>
          Plan.JoinOp(
            l.asInstanceOf[Plan[(Any, Any)]],
            r.asInstanceOf[Plan[(Any, Any)]],
            joinStrategy,
          ),
      )
    case op @ Plan.LeftOuterJoinOp(left, right, joinStrategy) =>
      across(
        op,
        left,
        right,
        (l, r) =>
          Plan.LeftOuterJoinOp(
            l.asInstanceOf[Plan[(Any, Any)]],
            r.asInstanceOf[Plan[(Any, Any)]],
            joinStrategy,
          ),
      )
    case op @ Plan.RightOuterJoinOp(left, right, joinStrategy) =>
      across(
        op,
        left,
        right,
        (l, r) =>
          Plan.RightOuterJoinOp(
            l.asInstanceOf[Plan[(Any, Any)]],
            r.asInstanceOf[Plan[(Any, Any)]],
            joinStrategy,
          ),
      )
    case op @ Plan.FullOuterJoinOp(left, right, joinStrategy) =>
      across(
        op,
        left,
        right,
        (l, r) =>
          Plan.FullOuterJoinOp(
            l.asInstanceOf[Plan[(Any, Any)]],
            r.asInstanceOf[Plan[(Any, Any)]],
            joinStrategy,
          ),
      )
    case op @ Plan.CoGroupOp(left, right) =>
      across(
        op,
        left,
        right,
        (l, r) =>
          Plan.CoGroupOp(l.asInstanceOf[Plan[(Any, Any)]], r.asInstanceOf[Plan[(Any, Any)]]),
      )
    case op @ Plan.ExtremumByKeyOp(source, minimum) =>
      along(
        op,
        source,
        child => Plan.ExtremumByKeyOp(child.asInstanceOf[Plan[(Int, Int)]], minimum),
      )
    case op @ Plan.MapPartitionsOp(source, f) =>
      along(
        op,
        source,
        child =>
          Plan.MapPartitionsOp(
            child.asInstanceOf[Plan[Any]],
            f.asInstanceOf[Iterator[Any] => Iterator[Any]],
          ),
      )
    case op @ Plan.RepartitionOp(source, numPartitions) =>
      along(op, source, child => Plan.RepartitionOp(child.asInstanceOf[Plan[Any]], numPartitions))
    case op @ Plan.CoalesceOp(source, numPartitions) =>
      along(op, source, child => Plan.CoalesceOp(child.asInstanceOf[Plan[Any]], numPartitions))
    case op @ Plan.PartitionByOp(source, numPartitions) =>
      along(
        op,
        source,
        child => Plan.PartitionByOp(child.asInstanceOf[Plan[(Any, Any)]], numPartitions),
      )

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

  private def along(plan: Plan[?], source: Plan[?], rebuild: Plan[?] => Plan[?]): Plan[?] =
    val next = walk(source)
    if next.asInstanceOf[AnyRef] eq source.asInstanceOf[AnyRef] then plan else rebuild(next)

  private def across(
      plan: Plan[?],
      left: Plan[?],
      right: Plan[?],
      rebuild: (Plan[?], Plan[?]) => Plan[?],
  ): Plan[?] =
    val l = walk(left)
    val r = walk(right)
    if (l.asInstanceOf[AnyRef] eq left.asInstanceOf[AnyRef]) &&
      (r.asInstanceOf[AnyRef] eq right.asInstanceOf[AnyRef])
    then plan
    else rebuild(l, r)

  private def same(before: Vector[Plan[?]], after: Vector[Plan[?]]): Boolean =
    before.corresponds(after)((left, right) =>
      left.asInstanceOf[AnyRef] eq right.asInstanceOf[AnyRef],
    )
