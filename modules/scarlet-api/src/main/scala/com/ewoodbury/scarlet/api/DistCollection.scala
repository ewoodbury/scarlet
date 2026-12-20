package com.ewoodbury.scarlet.api

import java.lang.reflect.InvocationTargetException

import com.ewoodbury.scarlet.core.*

/**
 * A lazy, immutable representation of a "distributed" collection. Operations build up a Plan,
 * execution is deferred until an action is called.
 *
 * This is the primary user-facing API for Scarlet, providing familiar transformation and action
 * operations for distributed data processing.
 *
 * @param plan
 *   The logical plan defining how to compute this collection.
 * @tparam A
 *   The type of elements in the collection.
 */
final case class DistCollection[A](plan: Plan[A]):

  // --- Helper to view the plan ---
  override def toString: String = s"DistCollection(plan = $plan)"

  /**
   * The single erasure point for key-value plan refinement. `Plan` is invariant, so the
   * `A =:= (K, V)` evidence cannot be applied substitutionally and the cast is required; it is
   * safe because every caller provides that evidence.
   */
  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  private def kvPlan[K, V](using A =:= (K, V)): Plan[(K, V)] =
    this.plan.asInstanceOf[Plan[(K, V)]]

  /**
   * The erasure point for a wide-row plan. `Plan` is invariant, so `A =:= WideRow` cannot be
   * applied substitutionally. The cast is safe because every caller provides that evidence.
   */
  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  private def widePlan(using A =:= WideRow): Plan[WideRow] =
    this.plan.asInstanceOf[Plan[WideRow]]

  // --- Basic Transformations ---

  /**
   * Transformation: Applies a mapping function lazily. Returns a new DistCollection representing
   * the result of the map. Does not trigger computation.
   */
  def map[B](f: A => B)(using input: ElemKind[A], output: ElemKind[B]): DistCollection[B] =
    DistCollection(ElemChain.map(this.plan, f).getOrElse(Plan.MapOp(this.plan, f)))

  /**
   * Transformation: Applies a filter predicate lazily. Returns a new DistCollection representing
   * the filtered result. Does not trigger computation.
   */
  def filter(p: A => Boolean)(using ElemKind[A]): DistCollection[A] =
    DistCollection(ElemChain.filter(this.plan, p).getOrElse(Plan.FilterOp(this.plan, p)))

  /**
   * Filters one wide-row column against a constant. A null in that column is dropped. A compare
   * the closed set does not name stays on the row path.
   */
  def filterColumn(ordinal: Int, compare: ColumnCompare)(using
      ev: A =:= WideRow,
  ): DistCollection[WideRow] =
    DistCollection(
      WideRel.map(widePlan)(rel => Rel.Filter(rel, ordinal, compare)),
    )

  /**
   * Drops, reorders, or renames wide-row columns. This does not compute a new column. `spec` is
   * output order: each pair is a source ordinal and the output name.
   */
  def projectColumns(spec: Vector[(Int, String)])(using
      ev: A =:= WideRow,
  ): DistCollection[WideRow] =
    DistCollection(
      WideRel.map(widePlan)(rel => Rel.Project(rel, spec.map((o, name) => Expr.Col(o) -> name))),
    )

  /**
   * Appends one computed column. Arithmetic uses the wider input: double, then float, then long,
   * then int. A decimal add, subtract, or multiply stays exact. An int beside a decimal is
   * `decimal(10, 0)`, and a long is `decimal(18, 0)`. A decimal beside a float widens to double. A
   * decimal divide stores 18 digits at a scale from 4 through 8 and rounds half away from zero. A
   * compare yields bool. Null in an input yields null. Divide refuses a present zero. `length` of
   * a string is an int. Other string expressions are not in this set. The input columns must be
   * known.
   */
  def compute(expr: ColumnExpr, name: String)(using ev: A =:= WideRow): DistCollection[WideRow] =
    val fields = WideFields.known(widePlan).getOrElse {
      throw new IllegalArgumentException("a computed column needs known input columns")
    }
    val _ = ColumnExpr.checked(expr, fields, name)
    val kept = fields.zipWithIndex.map((f, o) => Expr.Col(o) -> f.name)
    DistCollection(
      WideRel.map(widePlan)(rel => Rel.Project(rel, kept :+ (Expr.of(expr) -> name))),
    )

  /**
   * Inner join on one int or long column. The right side is the build. A known build count at or
   * under the broadcast threshold broadcasts. Anything else hashes. A null key is dropped. A null
   * payload stays. Output is every left column, then every right column except the key.
   */
  def joinColumns(right: DistCollection[WideRow], leftKey: Int, rightKey: Int)(using
      ev: A =:= WideRow,
  ): DistCollection[WideRow] = wideJoin(right, leftKey, rightKey, None, outer = false)

  /** Inner hash join on one int or long column. The right side is the build. */
  def hashJoinColumns(right: DistCollection[WideRow], leftKey: Int, rightKey: Int)(using
      ev: A =:= WideRow,
  ): DistCollection[WideRow] =
    wideJoin(right, leftKey, rightKey, Some(false), outer = false)

  /**
   * Broadcasts `right` as the build and probes this collection. The matched rows are the same
   * multiset as [[hashJoinColumns]].
   */
  def broadcastJoinColumns(right: DistCollection[WideRow], leftKey: Int, rightKey: Int)(using
      ev: A =:= WideRow,
  ): DistCollection[WideRow] =
    wideJoin(right, leftKey, rightKey, Some(true), outer = false)

  /**
   * Left outer join on one int or long column. The right side is the build. A known build count at
   * or under the broadcast threshold broadcasts. Anything else hashes. A null key is dropped. Each
   * unmatched left row is kept once. A missing partner is invalid. A stored zero stays present.
   */
  def leftJoinColumns(right: DistCollection[WideRow], leftKey: Int, rightKey: Int)(using
      ev: A =:= WideRow,
  ): DistCollection[WideRow] = wideJoin(right, leftKey, rightKey, None, outer = true)

  /** Left outer hash join on one int or long column. The right side is the build. */
  def hashLeftJoinColumns(right: DistCollection[WideRow], leftKey: Int, rightKey: Int)(using
      ev: A =:= WideRow,
  ): DistCollection[WideRow] =
    wideJoin(right, leftKey, rightKey, Some(false), outer = true)

  /**
   * Broadcasts `right` as the build and keeps unmatched rows of this collection. The rows are the
   * same multiset as [[hashLeftJoinColumns]].
   */
  def broadcastLeftJoinColumns(right: DistCollection[WideRow], leftKey: Int, rightKey: Int)(using
      ev: A =:= WideRow,
  ): DistCollection[WideRow] =
    wideJoin(right, leftKey, rightKey, Some(true), outer = true)

  /**
   * Groups by one int, long, or string column. A numeric measure emits count, sum, min, and max. A
   * string measure emits count, min, and max, and has no sum. A null key is dropped. A null
   * measure is counted and skipped by the other aggregates. One pass. This does not build value
   * lists.
   */
  def groupColumns(key: Int, measure: Int)(using ev: A =:= WideRow): DistCollection[WideRow] =
    DistCollection(GroupPlan.one(widePlan, key, measure))

  /**
   * Groups by each key and emits count, then one column per measure, in list order. A shape the
   * existing kernels already run stays on those kernels. A null key is dropped. First-seen key
   * order is the order of a shape those kernels do not run.
   */
  def groupColumns(keys: Vector[Int], measures: Vector[Measure])(using
      ev: A =:= WideRow,
  ): DistCollection[WideRow] =
    DistCollection(GroupPlan.listed(widePlan, keys, measures))

  /**
   * Groups by two columns, each an int, a long, or a string. A numeric measure emits count, sum,
   * min, and max. A string measure emits count, min, and max, and has no sum. A null in either key
   * is dropped. A null measure is counted and skipped by the other aggregates. This does not call
   * `groupByKey`.
   */
  def groupColumns(key: Int, key2: Int, measure: Int)(using
      ev: A =:= WideRow,
  ): DistCollection[WideRow] =
    DistCollection(GroupPlan.two(widePlan, key, key2, measure))

  /**
   * Exact distinct count of one int, long, or string column. Nulls are skipped. An empty string
   * counts. Empty input, and a column of only nulls, return zero. This does not spill.
   */
  def countDistinctColumn(ordinal: Int)(using ev: A =:= WideRow): Long =
    WideFields.known(widePlan).foreach { fields =>
      val field = fields.lift(ordinal).getOrElse {
        throw new IllegalArgumentException(s"column $ordinal outside width ${fields.size}")
      }
      field.kind match
        case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Utf8 => ()
        case other => throw new IllegalArgumentException(s"distinct of $other is not supported")
    }
    DistCollection.service.countWideDistinct(widePlan, ordinal)

  /**
   * Groups by one int, long, or string column and appends an exact distinct count of one int,
   * long, or string column. The four aggregates stay. The distinct column may differ from the
   * measure. A null key is dropped. A null distinct value is skipped. An empty string counts.
   */
  def groupDistinct(key: Int, measure: Int, distinct: Int)(using
      ev: A =:= WideRow,
  ): DistCollection[WideRow] =
    DistCollection(GroupPlan.distinct(widePlan, key, None, measure, distinct))

  /**
   * Groups by two columns and appends one exact distinct count. The measure and the null rules
   * match [[groupDistinct]].
   */
  def groupDistinct(key: Int, key2: Int, measure: Int, distinct: Int)(using
      ev: A =:= WideRow,
  ): DistCollection[WideRow] =
    DistCollection(GroupPlan.distinct(widePlan, key, Some(key2), measure, distinct))

  /** Appends the min of one other string. Count, min, and max stay. A null string is skipped. */
  def groupStringMin(key: Int, measure: Int, textMin: Int)(using
      ev: A =:= WideRow,
  ): DistCollection[WideRow] =
    DistCollection(GroupPlan.stringMin(widePlan, key, measure, textMin, None))

  /** [[groupStringMin]] with an exact distinct count appended after the second min. */
  def groupStringMin(key: Int, measure: Int, textMin: Int, distinct: Int)(using
      ev: A =:= WideRow,
  ): DistCollection[WideRow] =
    DistCollection(GroupPlan.stringMin(widePlan, key, measure, textMin, Some(distinct)))

  /** Appends the sum of one other int or long. An average is that sum divided by the count. */
  def groupSum(key: Int, measure: Int, sum2: Int, distinct: Int)(using
      ev: A =:= WideRow,
  ): DistCollection[WideRow] =
    DistCollection(GroupPlan.sum(widePlan, key, measure, sum2, distinct))

  /** Sorts by one int, long, or string, then an optional second of those kinds. */
  def sortColumn(ordinal: Int, descending: Boolean, second: Option[Int] = None)(using
      ev: A =:= WideRow,
  ): DistCollection[WideRow] =
    val fields = WideFields.known(widePlan).getOrElse {
      throw new IllegalArgumentException("sort needs a wide schema")
    }
    acceptSort(fields, ordinal)
    second.foreach(next => acceptSort(fields, next))
    val keys = second match
      case Some(next) => Vector(SortKey(ordinal, descending), SortKey(next, false))
      case None => Vector(SortKey(ordinal, descending))
    DistCollection(
      WideRel.map(widePlan)(rel => Rel.Sort(rel, keys)),
    )

  private def wideJoin(
      right: DistCollection[WideRow],
      leftOrdinal: Int,
      rightOrdinal: Int,
      broadcast: Option[Boolean],
      outer: Boolean,
  )(using ev: A =:= WideRow): DistCollection[WideRow] =
    val left = JoinKey(leftOrdinal)
    val key = JoinKey(rightOrdinal)
    val joined = WideRel.join(widePlan, right.plan) { (leftRel, rightRel) =>
      Rel.Join(leftRel, rightRel, left, key, broadcast, outer)
    }
    DistCollection(joined)

  private def acceptSort(fields: Vector[ColumnField], ordinal: Int): Unit =
    val field = fields.lift(ordinal).getOrElse {
      throw new IllegalArgumentException(s"column $ordinal outside width ${fields.size}")
    }
    field.kind match
      case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Utf8 => ()
      case other =>
        throw new IllegalArgumentException(s"sort column ${field.name} is $other")

  /**
   * Keeps the first `count` rows in the child order. A negative count is refused. This is not
   * [[take]].
   */
  def limitColumns(count: Int)(using ev: A =:= WideRow): DistCollection[WideRow] =
    limitColumns(count, 0)

  /** Drops `skip` rows, then keeps `count`. A negative count or skip is refused. */
  def limitColumns(count: Int, skip: Int)(using ev: A =:= WideRow): DistCollection[WideRow] =
    require(count >= 0, "limit must not be negative")
    require(skip >= 0, "offset must not be negative")
    DistCollection(
      WideRel.map(widePlan)(rel => Rel.Limit(rel, count, skip)),
    )

  /**
   * Sums one long column. A null slot contributes nothing. The total wraps. A columnar plan adds
   * that column with the existing long sum and does not decode the row.
   */
  def sumLongColumn(ordinal: Int)(using ev: A =:= WideRow): Long =
    DistCollection.service.sumWideLong(widePlan, ordinal)

  /**
   * Minimum of one int column. A null slot is skipped. An empty column, or a column of only nulls,
   * returns zero. A columnar plan reads that column and does not decode the row.
   */
  def minIntColumn(ordinal: Int)(using ev: A =:= WideRow): Int =
    DistCollection.service.minWideInt(widePlan, ordinal)

  /** Maximum of one int column. The empty rule matches [[minIntColumn]]. */
  def maxIntColumn(ordinal: Int)(using ev: A =:= WideRow): Int =
    DistCollection.service.maxWideInt(widePlan, ordinal)

  /** Minimum of one long column. The empty rule matches [[minIntColumn]]. */
  def minLongColumn(ordinal: Int)(using ev: A =:= WideRow): Long =
    DistCollection.service.minWideLong(widePlan, ordinal)

  /** Maximum of one long column. The empty rule matches [[minIntColumn]]. */
  def maxLongColumn(ordinal: Int)(using ev: A =:= WideRow): Long =
    DistCollection.service.maxWideLong(widePlan, ordinal)

  /**
   * Filters strings contained in a literal list. Lists of one to eight non-null strings are
   * recognized by the columnar planner and compared as dictionary codes. Other list sizes and
   * lists containing null use the scalar predicate path.
   */
  def filterStringIn(values: String*)(using ev: A =:= String): DistCollection[A] =
    filterStringLiterals(values.toVector)

  private def filterStringLiterals(values: Vector[String])(using
      ev: A =:= String,
  ): DistCollection[A] =
    val predicate = new DictionaryStringPredicate[A](values, ev)
    DistCollection(Plan.FilterOp(this.plan, predicate))

  /**
   * Transformation: Applies a flatMap function lazily. Returns a new DistCollection representing
   * the result of the flatMap. Does not trigger computation.
   */
  def flatMap[B](f: A => IterableOnce[B]): DistCollection[B] =
    DistCollection(Plan.FlatMapOp(this.plan, f))

  /**
   * Transformation: Applies a function to each partition as an iterator-in/iterator-out
   * transformation. Returns a new DistCollection representing the result. Does not trigger
   * computation.
   */
  def mapPartitions[B](f: Iterator[A] => Iterator[B]): DistCollection[B] =
    DistCollection(Plan.MapPartitionsOp(this.plan, f))

  /**
   * Transformation: Returns a new DistCollection with one copy of each element. A value that
   * appears in two partitions is kept once. Does not trigger computation.
   */
  def distinct(): DistCollection[A] =
    DistCollection(TypedDistinct.plan(this.plan))

  /**
   * Transformation: Returns a new DistCollection with the elements of two collections. Does not
   * trigger computation.
   */
  def union(other: DistCollection[A]): DistCollection[A] =
    DistCollection(TypedSet.union(this.plan, other.plan))

  /**
   * Transformation: Returns a new DistCollection with left rows that also appear in `other`.
   * Distinct keeps the first copy. `all` keeps one copy per matching pair. A null cell compares
   * equal. Does not trigger computation.
   */
  def intersect(other: DistCollection[A], all: Boolean = false): DistCollection[A] =
    DistCollection(TypedSet.intersect(this.plan, other.plan, all))

  /**
   * Transformation: Returns a new DistCollection with left rows that do not appear in `other`.
   * Distinct keeps the first copy. `all` subtracts multiplicities. A null cell compares equal.
   * Does not trigger computation.
   */
  def except(other: DistCollection[A], all: Boolean = false): DistCollection[A] =
    DistCollection(TypedSet.except(this.plan, other.plan, all))

  /** Appends one window column per call. Partition keys, then order keys, then the frame. */
  def windowColumns(
      partitions: Vector[Int],
      keys: Vector[SortKey],
      calls: Vector[WindowCall],
  )(using ev: A =:= WideRow): DistCollection[WideRow] =
    windowColumns(partitions, keys, calls, WindowFrame.default(keys))

  def windowColumns(
      partitions: Vector[Int],
      keys: Vector[SortKey],
      calls: Vector[WindowCall],
      frame: WindowFrame,
  )(using ev: A =:= WideRow): DistCollection[WideRow] =
    DistCollection(TypedWindow.plan(widePlan, partitions, keys, calls, frame))

  /**
   * Transformation: Rebalances data across exactly `numPartitions` partitions (shuffle-based).
   * Returns a new DistCollection. Does not trigger computation.
   */
  def repartition(numPartitions: Int): DistCollection[A] =
    DistCollection(Plan.RepartitionOp(this.plan, numPartitions))

  /**
   * Transformation: Coalesces data into `numPartitions` partitions. Currently implemented via a
   * shuffle for simplicity. Returns a new DistCollection. Does not trigger computation.
   */
  def coalesce(numPartitions: Int): DistCollection[A] =
    DistCollection(Plan.CoalesceOp(this.plan, numPartitions))

  /**
   * Transformation: Explicitly partitions a key-value dataset by key using the runtime's
   * configured partitioner into `numPartitions` partitions.
   */
  def partitionBy[K, V](numPartitions: Int)(using ev: A =:= (K, V)): DistCollection[(K, V)] =
    DistCollection(Plan.PartitionByOp(kvPlan, numPartitions))

  // --- Key-Value Transformations ---

  /**
   * Transformation: Extracts the keys from the elements in the collection. Returns a new
   * DistCollection representing the keys. Does not trigger computation.
   */
  def keys[K, V](using ev: A =:= (K, V)): DistCollection[K] =
    DistCollection(TypedKeyValue.keys(kvPlan))

  /**
   * Transformation: Extracts the values from the elements in the collection. Returns a new
   * DistCollection representing the values. Does not trigger computation.
   */
  def values[K, V](using ev: A =:= (K, V)): DistCollection[V] =
    DistCollection(TypedKeyValue.values(kvPlan))

  /**
   * Transformation: Applies a function to the values of the elements in the collection. Returns a
   * new DistCollection representing the result of the map. Does not trigger computation.
   */
  def mapValues[K, V, B](f: V => B)(using ev: A =:= (K, V)): DistCollection[(K, B)] =
    DistCollection(TypedKeyValue.mapValues(kvPlan, f))

  /**
   * Maps the key of an `(Int, Int)` pair. A null key stays null and `f` is not called. The value
   * is unchanged. Generic [[map]] of an `(Int, Int)` pair is a
   * [[com.ewoodbury.scarlet.core.Plan.MapOp]] and lowers when the function declares
   * `Tuple2 => Tuple2`. This drops a hash partitioner, because the key changed: `partitionBy`,
   * then this map, then `countByKey` shuffles on the new key.
   */
  def mapIntKey(f: Int => Int)(using ev: A =:= (Int, Int)): DistCollection[(Int, Int)] =
    DistCollection(TypedKeyValue.mapIntKey(kvPlan, f))

  /**
   * Transformation: Filters the elements of the collection by the keys. Returns a new
   * DistCollection representing the filtered result. Does not trigger computation.
   */
  def filterKeys[K, V](p: K => Boolean)(using ev: A =:= (K, V)): DistCollection[(K, V)] =
    DistCollection(TypedKeyValue.filterSlot(kvPlan, ColumnPick.Key, p))

  /**
   * Transformation: Filters the elements of the collection by the values. Returns a new
   * DistCollection representing the filtered result. Does not trigger computation.
   */
  def filterValues[K, V](p: V => Boolean)(using ev: A =:= (K, V)): DistCollection[(K, V)] =
    DistCollection(TypedKeyValue.filterSlot(kvPlan, ColumnPick.Value, p))

  /**
   * Filters an int join result by its key. This explicit form can filter the three join columns
   * without constructing a `(Int, (Int, Int))` tuple for each row. A general `filter` reads that
   * tuple. On an int inner join it is columnar and drops a null component without calling the
   * predicate. An outer join stays on the row path.
   */
  def filterJoinKey(p: Int => Boolean)(using
      ev: A =:= (Int, (Int, Int)),
  ): DistCollection[A] =
    filterJoinColumn(p, IntJoinTriplePredicate.Slot.Key)

  /** Filters an int join result by the left value without constructing a row tuple. */
  def filterJoinLeft(p: Int => Boolean)(using
      ev: A =:= (Int, (Int, Int)),
  ): DistCollection[A] =
    filterJoinColumn(p, IntJoinTriplePredicate.Slot.LeftValue)

  /** Filters an int join result by the right value without constructing a row tuple. */
  def filterJoinRight(p: Int => Boolean)(using
      ev: A =:= (Int, (Int, Int)),
  ): DistCollection[A] =
    filterJoinColumn(p, IntJoinTriplePredicate.Slot.RightValue)

  private def filterJoinColumn(
      predicate: Int => Boolean,
      slot: IntJoinTriplePredicate.Slot,
  )(using ev: A =:= (Int, (Int, Int))): DistCollection[A] =
    val triplePredicate = new IntJoinTriplePredicate[A]:
      val selectedSlot: IntJoinTriplePredicate.Slot = slot
      def keep(value: Int): Boolean = predicate(value)
      def apply(value: A): Boolean =
        val (key, (left, right)) = ev(value)
        selectedSlot match
          case IntJoinTriplePredicate.Slot.Key => keep(key)
          case IntJoinTriplePredicate.Slot.LeftValue => keep(left)
          case IntJoinTriplePredicate.Slot.RightValue => keep(right)
    DistCollection(Plan.FilterOp(plan, triplePredicate))

  /**
   * Transformation: Applies a function to the values of the elements in the collection. Returns a
   * new DistCollection representing the result of the flatMap. Does not trigger computation.
   */
  def flatMapValues[K, V, B](f: V => IterableOnce[B])(using
      ev: A =:= (K, V),
  ): DistCollection[(K, B)] =
    DistCollection(Plan.FlatMapValuesOp(kvPlan, f))

  // --- Wide Transformations (require shuffles) ---

  /**
   * Transformation: Groups values by key, requiring a shuffle operation. A null key is dropped and
   * does not form a group. Returns a new DistCollection representing the grouped data. Does not
   * trigger computation.
   */
  def groupByKey[K, V](using ev: A =:= (K, V)): DistCollection[(K, Iterable[V])] =
    DistCollection(TypedAggregate.group(kvPlan))

  /**
   * Transformation: Counts rows per key, requiring a shuffle. A null key is dropped and does not
   * form a row. A null value is counted; the operator does not read it. Returns one `(key, count)`
   * pair per distinct key. The count is an `Int` and wraps on overflow, the same two's-complement
   * wrap `HashReduce` uses. Does not trigger computation.
   */
  def countByKey[K, V](using ev: A =:= (K, V)): DistCollection[(K, Int)] =
    DistCollection(TypedAggregate.count(kvPlan))

  /**
   * Counts and sums `(Int, Int)` values by key, requiring a shuffle. A null key is dropped. A null
   * value is counted and not added. The count is an `Int` and wraps. The sum is a `Long`. One
   * `(key, count, sum)` row per distinct key. Does not trigger computation.
   *
   * Generic `groupByKey.map` does not call this. The node is the witness, the way [[mapIntKey]]
   * is, and the planner does not inspect a grouped map.
   */
  def countSumByKey(using ev: A =:= (Int, Int)): DistCollection[(Int, Int, Long)] =
    DistCollection(TypedAggregate.countSum(kvPlan))

  /**
   * Minimum `(Int, Int)` value by key, requiring a shuffle. A null key is dropped. A null value is
   * skipped. A key whose values are all null emits no row. One `(key, value)` row per distinct key
   * that has a present value. Does not trigger computation.
   *
   * Generic `groupByKey.map` does not call this. The node is the witness, the way
   * [[countSumByKey]] is, and the planner does not inspect a grouped map.
   */
  def minByKey(using ev: A =:= (Int, Int)): DistCollection[(Int, Int)] =
    DistCollection(TypedAggregate.extremum(kvPlan, minimum = true))

  /**
   * Maximum `(Int, Int)` value by key, requiring a shuffle. A null key is dropped. A null value is
   * skipped. A key whose values are all null emits no row. One `(key, value)` row per distinct key
   * that has a present value. Does not trigger computation.
   *
   * Generic `groupByKey.map` does not call this. The node is the witness, the way
   * [[countSumByKey]] is, and the planner does not inspect a grouped map.
   */
  def maxByKey(using ev: A =:= (Int, Int)): DistCollection[(Int, Int)] =
    DistCollection(TypedAggregate.extremum(kvPlan, minimum = false))

  /**
   * Counts and sums `(Long, Long)` values by key, requiring a shuffle. A null key is dropped. A
   * null value is counted and not added. The count is an `Int` and wraps. The sum is a `Long`. One
   * `(key, count, sum)` row per distinct key. Does not trigger computation.
   *
   * Generic `groupByKey.map` does not call this. The node is the witness, the way [[mapIntKey]]
   * is, and the planner does not inspect a grouped map.
   */
  def countSumByLongKey(using ev: A =:= (Long, Long)): DistCollection[(Long, Int, Long)] =
    DistCollection(TypedAggregate.countSum(kvPlan))

  /**
   * Counts and sums `(String, Int)` values by key, requiring a shuffle. A null key is dropped. An
   * empty string is a present key. A null value is counted and not added. The count is an `Int`
   * and wraps. The sum is a `Long`. One `(key, count, sum)` row per distinct key. Does not trigger
   * computation.
   *
   * Generic `groupByKey.map` does not call this. The node is the witness, the way [[mapIntKey]]
   * is, and the planner does not inspect a grouped map.
   */
  def countSumByStringKey(using ev: A =:= (String, Int)): DistCollection[(String, Int, Long)] =
    DistCollection(TypedAggregate.countSum(kvPlan))

  /**
   * Counts and sums `(Int, Long)` values by key, requiring a shuffle. A null key is dropped. A
   * null value is counted and not added. The count is an `Int` and wraps. The sum is a `Long`. One
   * `(key, count, sum)` row per distinct key. Does not trigger computation.
   *
   * Generic `groupByKey.map` does not call this. The node is the witness, the way [[mapIntKey]]
   * is, and the planner does not inspect a grouped map.
   */
  def countSumByIntLongKey(using ev: A =:= (Int, Long)): DistCollection[(Int, Int, Long)] =
    DistCollection(TypedAggregate.countSum(kvPlan))

  /**
   * Transformation: Reduces values by key using the provided function, requiring a shuffle
   * operation. Returns a new DistCollection representing the reduced data. Does not trigger
   * computation.
   *
   * `op` must be associative and commutative. Scarlet may combine values within each mapper
   * partition before the shuffle and again after; applying `op` in a different grouping must not
   * change the result. A null key is dropped and is not reduced.
   */
  def reduceByKey[K, V](using ev: A =:= (K, V))(op: (V, V) => V): DistCollection[(K, V)] =
    DistCollection(TypedAggregate.reduce(kvPlan, op))

  /**
   * Transformation: Sorts the collection by the specified key function, requiring a shuffle
   * operation. Returns a new DistCollection representing the sorted data. Does not trigger
   * computation.
   */
  def sortBy[B](keyFunc: A => B)(using ordering: Ordering[B]): DistCollection[A] =
    DistCollection(Plan.SortByOp(this.plan, keyFunc, ordering))

  /**
   * Sorts `(Int, Int)` pairs ascending by column 0. Stores [[com.ewoodbury.scarlet.core.Rel.Sort]]
   * of kind [[com.ewoodbury.scarlet.core.SortKind.IntKey]]. Generic [[sortBy]] stays an opaque
   * [[com.ewoodbury.scarlet.core.Plan.SortByOp]] and runs on the row path. A scan of int pairs
   * lowers to a columnar rank split. An int-pair filter, including a stack of one, sorts the
   * survivor index and does not gather first. One int-pair project, one `mapIntKey`, or one
   * `filterKeys` or `filterValues` immediately above that map, on that scan or filter stack lowers
   * too. Neither function is read. A null input key stays null, is not passed to `mapIntKey` or a
   * key predicate, and orders as zero. A second slot, a whole-row filter above that map, a second
   * map, `mapValues`, and any other child stay on the row path. A null `Int` key orders as zero
   * and the row is retained. This matches `sortBy(_._1)` and is not a null-safe ordering. A key or
   * value filter drops a null in that column before the sort, while the row path unboxes the null
   * to `0`. Over the budget, with spill on, the survivor index is spilled and dropped rows are not
   * written. At or under the budget, and whenever spill is off, the in-memory split runs and
   * writes nothing.
   */
  def sortByIntKey(using ev: A =:= (Int, Int)): DistCollection[(Int, Int)] =
    DistCollection(TypedSort.plan(kvPlan, SortKind.IntKey))

  /**
   * Sorts `(Int, Int)` pairs by column 1 descending, then column 0 ascending. Stores
   * [[com.ewoodbury.scarlet.core.Rel.Sort]] of kind
   * [[com.ewoodbury.scarlet.core.SortKind.IntValueDesc]]. Generic [[sortBy]] stays an opaque
   * [[com.ewoodbury.scarlet.core.Plan.SortByOp]] and runs on the row path. A scan of int pairs, or
   * a filter chain over one, lowers. One `mapIntKey`, and one `filterKeys` or `filterValues`
   * immediately above it, lower too. One int-pair project on that scan or filter stack lowers. One
   * int `mapValues` on that scan or filter stack lowers. Neither function is read. A null value
   * stays null and is not passed to `mapValues`. `take(n)` is a bounded heap of `n` rows when `n`
   * is below the live row count, and the full sort when `n` covers every live row. Collect is that
   * same full order. A second map, a slot above that project or above `mapValues`, a second slot,
   * a whole-row filter, an aggregate, or a join under the sort stays on the row path. A null value
   * or key orders as zero and stays null. Ties keep input order.
   */
  def sortByIntValueDesc(using ev: A =:= (Int, Int)): DistCollection[(Int, Int)] =
    DistCollection(TypedSort.plan(kvPlan, SortKind.IntValueDesc))

  /**
   * Sorts `(Long, Long)` pairs ascending by column 0. Stores
   * [[com.ewoodbury.scarlet.core.Rel.Sort]] of kind
   * [[com.ewoodbury.scarlet.core.SortKind.LongKey]]. Generic [[sortBy]] stays an opaque
   * [[com.ewoodbury.scarlet.core.Plan.SortByOp]] and runs on the row path. A scan of long pairs,
   * or key and value filters over that scan, lowers to a columnar rank split. Those filters sort
   * the survivor index. A long-pair row filter does the same, including a stack of one. One
   * long-pair project on that scan or filter stack lowers too. One key or value filter immediately
   * above that project lowers too. Neither function is read. `mapValues`, a second map, a second
   * slot, a whole-row filter above that project, and any other map, aggregate, or join under the
   * sort stay on the row path, as does a filter, join, aggregate, or projection above the sort. A
   * null `Long` key orders as zero and the row is retained. This matches `sortBy(_._1)` and is not
   * a null-safe ordering. Over the budget, with spill on, a survivor index is spilled and dropped
   * rows are not written. A dense input still writes one sorted run per partition and merges
   * `spillFanIn` at a time. One input partition is still sorted in memory. At or under the budget,
   * and whenever spill is off, the in-memory split runs and writes nothing.
   */
  def sortByLongKey(using ev: A =:= (Long, Long)): DistCollection[(Long, Long)] =
    DistCollection(TypedSort.plan(kvPlan, SortKind.LongKey))

  /**
   * Sorts `(String, Int)` pairs ascending by column 0. Stores
   * [[com.ewoodbury.scarlet.core.Rel.Sort]] of kind
   * [[com.ewoodbury.scarlet.core.SortKind.StringKey]]. Generic [[sortBy]] stays an opaque
   * [[com.ewoodbury.scarlet.core.Plan.SortByOp]] and runs on the row path. A scan of string pairs,
   * or key and value filters over that scan, lowers to a columnar rank split. Those filters sort
   * the survivor index. A whole-row string filter does the same, including a stack of one. A map,
   * aggregate, or join under the sort stays on the row path, as does a filter, join, aggregate, or
   * projection above it. A present key orders by `String.compareTo` (UTF-16 code units). A null
   * key orders as `""` and stays null. Ties keep input order. This matches
   * `sortBy(pair => if (pair._1 == null) "" else pair._1)`. Over the budget, with spill on, a
   * survivor index is spilled and dropped rows are not written. A dense input still writes one
   * sorted run per partition and merges `spillFanIn` at a time. One input partition is still
   * sorted in memory. At or under the budget, and whenever spill is off, the in-memory split runs
   * and writes nothing.
   */
  def sortByStringKey(using ev: A =:= (String, Int)): DistCollection[(String, Int)] =
    DistCollection(TypedSort.plan(kvPlan, SortKind.StringKey))

  /**
   * Sorts `(Long, Long)` pairs by column 1 descending, then column 0 ascending. Stores
   * [[com.ewoodbury.scarlet.core.Rel.Sort]] of kind
   * [[com.ewoodbury.scarlet.core.SortKind.LongValueDesc]]. Generic [[sortBy]] stays on the row
   * path. A scan, filters over that scan, one long-pair project, one key or value filter above
   * that project, or one `mapValues` on that scan or filter stack lowers. Neither function is
   * read. A second map, a slot above `mapValues`, a second slot, and a whole-row filter above the
   * project stay on the row path. A null orders as zero and stays null. Ties keep input order.
   */
  def sortByLongValueDesc(using ev: A =:= (Long, Long)): DistCollection[(Long, Long)] =
    DistCollection(TypedSort.plan(kvPlan, SortKind.LongValueDesc))

  /**
   * Sorts `(String, Int)` pairs by the int value descending, then the string key ascending. Stores
   * [[com.ewoodbury.scarlet.core.Rel.Sort]] of kind
   * [[com.ewoodbury.scarlet.core.SortKind.StringValueDesc]]. Generic [[sortBy]] stays on the row
   * path. A scan, filters over that scan, one string-pair project, one key or value filter above
   * that project, or one `mapValues` on that scan or filter stack lowers. Neither function is
   * read. A second map, a slot above `mapValues`, a second slot, and a whole-row filter above the
   * project stay on the row path. A present key orders by `String.compareTo`. A null key orders as
   * `""` and stays null. A null value orders as zero and stays null. Ties keep input order.
   */
  def sortByStringValueDesc(using ev: A =:= (String, Int)): DistCollection[(String, Int)] =
    DistCollection(TypedSort.plan(kvPlan, SortKind.StringValueDesc))

  /**
   * Sorts `(Int, Long)` ascending by the int key. A null key orders as zero and stays null. A null
   * long stays null. The widening, or filters of it, lowers. A second map stays on the row path.
   * Generic [[sortBy]] stays on the row path.
   */
  def sortByIntLongKey(using ev: A =:= (Int, Long)): DistCollection[(Int, Long)] =
    DistCollection(TypedSort.plan(kvPlan, SortKind.IntLongKey))

  /**
   * Sorts `(Int, Long)` by the long value descending, then the int key ascending. A null long
   * orders as zero and stays null. One `Long => Long` map of the widening lowers. A filter above
   * that map stays on the row path. Generic [[sortBy]] stays on the row path.
   */
  def sortByIntLongValueDesc(using ev: A =:= (Int, Long)): DistCollection[(Int, Long)] =
    DistCollection(TypedSort.plan(kvPlan, SortKind.IntLongValueDesc))

  /**
   * Transformation: Joins this collection with another collection by key, requiring a shuffle
   * operation. A null key is dropped on both sides and does not match, for every strategy. Returns
   * a new DistCollection representing the joined data. Does not trigger computation.
   */
  def join[K, V, W](other: DistCollection[(K, W)])(using
      ev: A =:= (K, V),
  ): DistCollection[(K, (V, W))] =
    DistCollection(TypedJoin.plan(kvPlan, other.plan, JoinPlace.Inner, None))

  /**
   * Transformation: Left-outer-joins this collection with another by key, requiring a shuffle.
   * Matching keys emit the cartesian product. A left row whose key is absent on the right is
   * emitted once with `None`. A null key never matches: a left null is kept with `None`, and a
   * right null matches nothing. Order is unspecified. The row executor always shuffle-hashes; a
   * strategy hint on the plan is ignored there. The columnar planner runs an int-pair left outer
   * join for an absent hint, a shuffle-hash hint, a broadcast hint, or an explicit sort-merge
   * hint. Returns a new DistCollection representing the joined data. Does not trigger computation.
   */
  def leftOuterJoin[K, V, W](other: DistCollection[(K, W)])(using
      ev: A =:= (K, V),
  ): DistCollection[(K, (V, Option[W]))] =
    DistCollection(TypedJoin.plan(kvPlan, other.plan, JoinPlace.Left, None))

  /**
   * Transformation: Right-outer-joins this collection with another by key, requiring a shuffle.
   * Matching keys emit the cartesian product. A right row whose key is absent on the left is
   * emitted once with `None`. A null key never matches: a right null is kept with `None`, and a
   * left null matches nothing. Order is unspecified. The row executor always shuffle-hashes; a
   * strategy hint on the plan is ignored there. The columnar planner runs an int-pair right outer
   * join for an absent hint, a shuffle-hash hint, a broadcast hint, or an explicit sort-merge
   * hint. Returns a new DistCollection representing the joined data. Does not trigger computation.
   */
  def rightOuterJoin[K, V, W](other: DistCollection[(K, W)])(using
      ev: A =:= (K, V),
  ): DistCollection[(K, (Option[V], W))] =
    DistCollection(TypedJoin.plan(kvPlan, other.plan, JoinPlace.Right, None))

  /**
   * Transformation: Full-outer-joins this collection with another by key, requiring a shuffle.
   * Matching keys emit the cartesian product with both values present. A key only on the left
   * emits each left row as `(Some, None)`. A key only on the right emits each right row as
   * `(None, Some)`. A null key never matches: each left null row is emitted once as
   * `(Some(v), None)`, and each right null row is emitted once as `(None, Some(w))`. Order is
   * unspecified. The row executor always shuffle-hashes; a strategy hint on the plan is ignored
   * there. The columnar planner runs an int-pair full outer join for an absent hint, a
   * shuffle-hash hint, a broadcast hint, or an explicit sort-merge hint. Returns a new
   * DistCollection representing the joined data. Does not trigger computation.
   */
  def fullOuterJoin[K, V, W](other: DistCollection[(K, W)])(using
      ev: A =:= (K, V),
  ): DistCollection[(K, (Option[V], Option[W]))] =
    DistCollection(TypedJoin.plan(kvPlan, other.plan, JoinPlace.Full, None))

  /**
   * Transformation: Joins this collection with another collection by key using shuffle-hash join.
   * A null key is dropped on both sides and does not match. Returns a new DistCollection
   * representing the joined data. Does not trigger computation.
   */
  def shuffleHashJoin[K, V, W](other: DistCollection[(K, W)])(using
      ev: A =:= (K, V),
  ): DistCollection[(K, (V, W))] =
    DistCollection(
      TypedJoin.plan(
        kvPlan,
        other.plan,
        JoinPlace.Inner,
        Some(JoinHint.ShuffleHash),
      ),
    )

  /**
   * Transformation: Joins this collection with another collection by key using sort-merge join. A
   * null key is dropped on both sides before ordering and does not match. Returns a new
   * DistCollection representing the joined data. Does not trigger computation.
   */
  def sortMergeJoin[K, V, W](other: DistCollection[(K, W)])(using
      ev: A =:= (K, V),
  ): DistCollection[(K, (V, W))] =
    DistCollection(
      TypedJoin.plan(
        kvPlan,
        other.plan,
        JoinPlace.Inner,
        Some(JoinHint.SortMerge),
      ),
    )

  /**
   * Transformation: Joins this collection with another collection by key using broadcast-hash
   * join. The result matches a shuffle-hash join in multiplicity, values, and null semantics.
   * Order is unspecified. Returns a new DistCollection representing the joined data. Does not
   * trigger computation.
   */
  def broadcastJoin[K, V, W](other: DistCollection[(K, W)])(using
      ev: A =:= (K, V),
  ): DistCollection[(K, (V, W))] =
    DistCollection(
      TypedJoin.plan(
        kvPlan,
        other.plan,
        JoinPlace.Inner,
        Some(JoinHint.Broadcast),
      ),
    )

  /**
   * Sums the left value of an int inner join once per match, grouped by the join key.
   *
   * The plan stores the sum as a [[com.ewoodbury.scarlet.core.Rel.Aggregate]] over the wide
   * [[com.ewoodbury.scarlet.core.Rel.Join]] of the two pair scans, so the column path lowers it
   * onto the wide join and grouped sums SQL runs, and the per-side aggregates run on the int-key
   * group kernel. An explicit broadcast hint keeps the broadcast join; every other hint joins by
   * shuffle hash. A null key was already dropped by the join and never matches. A null left value
   * that matches adds as zero, and a group whose matched values were all null publishes the zero a
   * hand-written `toLong` unboxes to. A plan that is not an int inner join, and any kernel that
   * declines, stays on the row path.
   */
  def sumJoinLeft(using ev: A =:= (Int, (Int, Int))): DistCollection[(Int, Long)] =
    sumJoinColumn(JoinSumColumn.Left)

  /** Sums the right value of an int inner join once per match, grouped by the join key. */
  def sumJoinRight(using ev: A =:= (Int, (Int, Int))): DistCollection[(Int, Long)] =
    sumJoinColumn(JoinSumColumn.Right)

  private def sumJoinColumn(column: JoinSumColumn)(using
      ev: A =:= (Int, (Int, Int)),
  ): DistCollection[(Int, Long)] =
    plan match
      case Plan.RelOp(Rel.Join(_, _, _, _, _, false, JoinPlace.Inner, hint), sources)
          if sources.size == 2 =>
        val pair =
          Schema(
            Vector(
              ColumnField("k", ColumnKind.Int32),
              ColumnField("v", ColumnKind.Int32),
            ),
          )
        DistCollection(
          Plan.RelOp(
            Rel.Aggregate(
              Rel.Join(
                Rel.Scan(pair),
                Rel.Scan(pair),
                JoinKey(0),
                JoinKey(0),
                Option.when(hint.contains(JoinHint.Broadcast))(true),
                outer = false,
                JoinPlace.Wide,
                None,
              ),
              Vector(0),
              Vector(Measure.Sum(if column eq JoinSumColumn.Left then 1 else 2)),
              None,
            ),
            sources,
          ),
        )
      case _ =>
        DistCollection(
          TypedAggregate.reduce(Plan.MapOp(plan, new JoinSumProjection[A](column, ev)), LongSum),
        )

  /**
   * Transformation: Co-groups this collection with another collection by key, requiring a shuffle
   * operation. A null key is dropped on either side and does not form a group. Returns a new
   * DistCollection representing the co-grouped data. Does not trigger computation.
   */
  def cogroup[K, V, W](other: DistCollection[(K, W)])(using
      ev: A =:= (K, V),
  ): DistCollection[(K, (Iterable[V], Iterable[W]))] =
    DistCollection(Plan.CoGroupOp(kvPlan, other.plan))

  // --- Actions ---

  /**
   * Action: Executes the plan and returns the results as a single local Iterable. This triggers
   * the computation using the registered ExecutionService.
   */
  def collect(): Iterable[A] =
    DistCollection.service.execute(this.plan)

  /**
   * Action: like [[collect]], but the action runs under per-query `options` — a memory limit,
   * spill caps, a timeout, and a cooperative cancellation token. The options apply to this action
   * only and never mutate the process conf; workers inherit them.
   */
  def collect(options: QueryOptions): Iterable[A] =
    QueryOptions.using(options)(DistCollection.service.execute(this.plan))

  /**
   * Action: Executes the plan and returns the count of elements. This triggers computation. A
   * columnar plan counts column lengths and does not build a `Seq`.
   */
  def count(): Long =
    DistCollection.service.count(this.plan)

  /** Action: like [[count]], but the action runs under per-query `options`. */
  def count(options: QueryOptions): Long =
    QueryOptions.using(options)(DistCollection.service.count(this.plan))

  /**
   * Introspection: Returns the stable, readable description of what this collection will run — the
   * plan, and the path the planner chooses for it (columnar with its physical operator tree, or
   * row fallback with the refusal reason). This executes nothing: no action runs and no user
   * function is called.
   */
  def explain(): String =
    DistCollection.service.explain(this.plan)

  /**
   * Action: like [[collect]], but returns the rows together with the metrics of the run that
   * produced them. The run gets its own metrics sink, so concurrent measured actions never mix
   * numbers.
   */
  def collectMeasured(): Measured[Iterable[A]] =
    DistCollection.service.collectMeasured(this.plan)

  /**
   * Action: like [[count]], but returns the count together with the metrics of the run. The action
   * returns a scalar, so `outputRows` is `None`.
   */
  def countMeasured(): Measured[Long] =
    DistCollection.service.countMeasured(this.plan)

  /**
   * Action: Sums an `Int` collection as a `Long`, a `Long` collection as a `Long`, or a `Double`
   * collection as a `Double`. Empty input returns zero. An `Int` sum does not wrap. A `Long` sum
   * wraps. A columnar plan adds the finished column and does not build a `Seq`.
   */
  def sum[R](using result: DistCollection.SumOf[A, R]): R =
    result(this.plan)

  /**
   * Action: Sums `(Int, Int)` values by key as a `Long` and folds those group sums into one
   * `Long`. Empty input returns zero. A null component drops the row before a preceding filter or
   * pair map. Any other cell type fails. The total does not wrap at `Int`. A source of int pairs
   * runs the wide kernel and does not build a `Seq`. A preceding `filter`, `filterKeys`,
   * `filterValues`, or pair `map` runs inside that scan and does not build the filtered or
   * projected pairs. Primitive source descriptors provide the type for empty sources. Any other
   * shape sums through the row engine. `reduceByKey` still applies its `(Int, Int) => Int`
   * operator.
   */
  def groupedSum(using ev: A =:= (Int, Int)): Long =
    DistCollection.service.groupedSum(kvPlan)

  /**
   * Action: Executes the plan and returns the first n elements. This triggers computation.
   */
  def take(n: Int): List[A] =
    DistCollection.service.take(this.plan, n).toList

  /**
   * Action: Executes the plan and returns the first element. This triggers computation.
   */
  def first(): A =
    take(1).headOption.getOrElse(throw new NoSuchElementException("Collection is empty"))

  /**
   * Action: Executes the plan and reduces all elements using the given function. This triggers
   * computation.
   */
  def reduce(op: (A, A) => A): A =
    collect().reduceOption(op).getOrElse(throw new NoSuchElementException("Collection is empty"))

  /**
   * Action: Executes the plan and folds all elements using the given initial value and function.
   * This triggers computation.
   */
  def fold(initial: A)(op: (A, A) => A): A = collect().fold(initial)(op)

  /**
   * Action: Executes the plan and aggregates the elements using the given functions. This triggers
   * computation. `seqOp` is applied per partition starting from `zero`; `combOp` combines the
   * per-partition accumulators. Empty input returns `zero` without invoking either function.
   */
  def aggregate[B](zero: B)(seqOp: (B, A) => B, combOp: (B, B) => B): B = {
    val partitions = DistCollection.service.executePartitions(this.plan)
    if (partitions.forall(_.data.isEmpty)) zero
    else
      partitions
        .map(partition => partition.data.foldLeft(zero)(seqOp))
        .reduceOption(combOp)
        .getOrElse(zero)
  }

  /**
   * Action: Executes the plan and applies the given function to each element. This triggers
   * computation.
   */
  def foreach(f: A => Unit): Unit = collect().foreach(f)

end DistCollection

/**
 * String literal predicate. [[literals]] is the membership source: [[apply]] is final and tests an
 * immutable set built from that vector, so the planner and the row path cannot disagree. The
 * planner reads [[literals]] and does not call [[apply]].
 */
private[scarlet] final class DictionaryStringPredicate[A](
    val literals: Vector[String],
    ev: A =:= String,
) extends (A => Boolean):

  private val membership: Set[String] = literals.toSet

  final def apply(value: A): Boolean = membership.contains(ev(value))

/** Internal marker for a tuple-free predicate over one int join column. */
private[scarlet] trait IntJoinTriplePredicate[A] extends (A => Boolean):
  def selectedSlot: IntJoinTriplePredicate.Slot
  def keep(value: Int): Boolean

private[scarlet] object IntJoinTriplePredicate:
  enum Slot:
    case Key, LeftValue, RightValue

// Companion object for creating a DistCollection from a source
object DistCollection:

  /**
   * Sum of an `Int` or `Long` column as a `Long`, a `Double` column as a `Double`, or a `Float`
   * column as a `Float`.
   */
  trait SumOf[A, R]:
    def apply(plan: Plan[A]): R

  object SumOf:
    given SumOf[Int, Long] with
      def apply(plan: Plan[Int]): Long = service.sumInt(plan)

    given SumOf[Long, Long] with
      def apply(plan: Plan[Long]): Long = service.sumLong(plan)

    given SumOf[Double, Double] with
      def apply(plan: Plan[Double]): Double = service.sumDouble(plan)

    given SumOf[Float, Float] with
      def apply(plan: Plan[Float]): Float = service.sumFloat(plan)

  /**
   * Loads the execution module while the registry is still empty. A missing module leaves
   * registration to the caller. A load that throws is not cached, so the next action retries it.
   * The module's `initialize` is idempotent. The cause of an [[InvocationTargetException]] from
   * that call is rethrown.
   */
  // `initialize` is static, so the reflective receiver is null.
  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private lazy val serviceLoaded: Unit = {
    val module =
      try Some(Class.forName("com.ewoodbury.scarlet.execution.ExecutionModuleInit"))
      catch {
        case _: ClassNotFoundException => None
      }
    module.foreach { clazz =>
      val method = clazz.getMethod("initialize")
      try {
        method.invoke(null)
        ()
      } catch {
        case wrapped: InvocationTargetException =>
          throw wrapped.getCause
      }
    }
  }

  /**
   * The registered service. Skips the module load when a service is already installed, so a custom
   * service is never reached through a broken module.
   */
  private def service: ExecutionService = {
    if (ExecutionService.unregistered) {
      serviceLoaded
    }
    ExecutionService.get
  }

  /**
   * Creates a DistCollection from an existing Iterable data source, splitting it into exactly
   * `numPartitions` partitions. Records are distributed deterministically: input order is
   * preserved within each partition, and earlier records land in earlier partitions. Empty inputs
   * produce exactly `numPartitions` empty partitions.
   *
   * @param data
   *   The source data.
   * @param numPartitions
   *   The desired number of partitions; must be positive.
   * @return
   *   A new DistCollection.
   */
  def apply[A](data: Iterable[A], numPartitions: Int): DistCollection[A] =
    DistCollectionSource.fromIterable(data, numPartitions)

  /**
   * Partitions a primitive `Int` array. Each partition is an
   * [[com.ewoodbury.scarlet.core.IntArrays]] copy of its range. The caller's array is not
   * retained, and the partition array is not publicly mutable.
   */
  def ofInts(values: Array[Int], numPartitions: Int): DistCollection[Int] =
    DistCollectionSource.ofInts(values, numPartitions)

  /**
   * Partitions a primitive `Long` array. Each partition is a
   * [[com.ewoodbury.scarlet.core.LongArrays]] copy of its range. The caller's array is not
   * retained, and the partition array is not publicly mutable.
   */
  def ofLongs(values: Array[Long], numPartitions: Int): DistCollection[Long] =
    DistCollectionSource.ofLongs(values, numPartitions)

  /**
   * Partitions a primitive `Boolean` array. Each partition is a
   * [[com.ewoodbury.scarlet.core.BoolArrays]] copy of its range. The caller's array is not
   * retained, and the partition array is not publicly mutable.
   */
  def ofBools(values: Array[Boolean], numPartitions: Int): DistCollection[Boolean] =
    DistCollectionSource.ofBools(values, numPartitions)

  /**
   * Partitions a `String` array. Each partition is a [[com.ewoodbury.scarlet.core.StringArrays]]
   * copy of its range. The caller's array is not retained, and the partition array is not publicly
   * mutable. The source descriptor is
   * [[com.ewoodbury.scarlet.core.Plan.SourceDescriptor.Strings]], including when the array is
   * empty. [[apply]] on an `Iterable[String]` stays
   * [[com.ewoodbury.scarlet.core.Plan.SourceDescriptor.Unknown]].
   */
  def ofStrings(values: Array[String], numPartitions: Int): DistCollection[String] =
    DistCollectionSource.ofStrings(values, numPartitions)

  /**
   * Partitions a primitive `Double` array. Each partition is a
   * [[com.ewoodbury.scarlet.core.DoubleArrays]] copy of its range. The caller's array is not
   * retained, and the partition array is not publicly mutable.
   */
  def ofDoubles(values: Array[Double], numPartitions: Int): DistCollection[Double] =
    DistCollectionSource.ofDoubles(values, numPartitions)

  /**
   * Partitions a primitive `Float` array. Each partition is a
   * [[com.ewoodbury.scarlet.core.FloatArrays]] copy of its range. The caller's array is not
   * retained, and the partition array is not publicly mutable.
   */
  def ofFloats(values: Array[Float], numPartitions: Int): DistCollection[Float] =
    DistCollectionSource.ofFloats(values, numPartitions)

  /**
   * Partitions primitive `(Int, Int)` keys and values. Each partition is an
   * [[com.ewoodbury.scarlet.core.IntPairArrays]] copy of its range and does not expose those
   * arrays.
   */
  def ofIntPairs(
      keys: Array[Int],
      values: Array[Int],
      numPartitions: Int,
  ): DistCollection[(Int, Int)] =
    DistCollectionSource.ofIntPairs(keys, values, numPartitions)

  /**
   * Partitions owned wide-row columns. Each partition is a
   * [[com.ewoodbury.scarlet.core.WideColumns]] slice of the same schema, including an empty slice.
   * The caller's arrays are copied by [[com.ewoodbury.scarlet.core.WideInput]] and are not
   * retained.
   */
  def ofColumns(inputs: Vector[WideInput], numPartitions: Int): DistCollection[WideRow] =
    DistCollectionSource.ofColumns(inputs, numPartitions)

  /**
   * Partitions primitive `(Long, Long)` keys and values. Each partition is a
   * [[com.ewoodbury.scarlet.core.LongPairArrays]] copy of its range and does not expose those
   * arrays. The descriptor is [[com.ewoodbury.scarlet.core.Plan.SourceDescriptor.LongPairs]].
   */
  def ofLongPairs(
      keys: Array[Long],
      values: Array[Long],
      numPartitions: Int,
  ): DistCollection[(Long, Long)] =
    DistCollectionSource.ofLongPairs(keys, values, numPartitions)

end DistCollection
