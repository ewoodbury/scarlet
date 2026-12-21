package com.ewoodbury.scarlet.api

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
final case class DistCollection[A](plan: Plan[A])
    extends DistCollectionSorts[A],
      DistCollectionJoins[A],
      DistCollectionActions[A]:

  // --- Helper to view the plan ---
  override def toString: String = s"DistCollection(plan = $plan)"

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
      WideRel.map(DistCollectionErasure.widePlan(plan))(rel => Rel.Filter(rel, ordinal, compare)),
    )

  /**
   * Drops, reorders, or renames wide-row columns. This does not compute a new column. `spec` is
   * output order: each pair is a source ordinal and the output name.
   */
  def projectColumns(spec: Vector[(Int, String)])(using
      ev: A =:= WideRow,
  ): DistCollection[WideRow] =
    DistCollection(
      WideRel.map(DistCollectionErasure.widePlan(plan))(rel =>
        Rel.Project(rel, spec.map((o, name) => Expr.Col(o) -> name)),
      ),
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
    val fields = WideFields.known(DistCollectionErasure.widePlan(plan)).getOrElse {
      throw new IllegalArgumentException("a computed column needs known input columns")
    }
    val _ = ColumnExpr.checked(expr, fields, name)
    val kept = fields.zipWithIndex.map((f, o) => Expr.Col(o) -> f.name)
    DistCollection(
      WideRel.map(DistCollectionErasure.widePlan(plan))(rel =>
        Rel.Project(rel, kept :+ (Expr.of(expr) -> name)),
      ),
    )

  /**
   * Groups by one int, long, or string column. A numeric measure emits count, sum, min, and max. A
   * string measure emits count, min, and max, and has no sum. A null key is dropped. A null
   * measure is counted and skipped by the other aggregates. One pass. This does not build value
   * lists.
   */
  def groupColumns(key: Int, measure: Int)(using ev: A =:= WideRow): DistCollection[WideRow] =
    DistCollection(GroupPlan.one(DistCollectionErasure.widePlan(plan), key, measure))

  /**
   * Groups by each key and emits count, then one column per measure, in list order. A shape the
   * existing kernels already run stays on those kernels. A null key is dropped. First-seen key
   * order is the order of a shape those kernels do not run.
   */
  def groupColumns(keys: Vector[Int], measures: Vector[Measure])(using
      ev: A =:= WideRow,
  ): DistCollection[WideRow] =
    DistCollection(GroupPlan.listed(DistCollectionErasure.widePlan(plan), keys, measures))

  /**
   * Groups by two columns, each an int, a long, or a string. A numeric measure emits count, sum,
   * min, and max. A string measure emits count, min, and max, and has no sum. A null in either key
   * is dropped. A null measure is counted and skipped by the other aggregates. This does not call
   * `groupByKey`.
   */
  def groupColumns(key: Int, key2: Int, measure: Int)(using
      ev: A =:= WideRow,
  ): DistCollection[WideRow] =
    DistCollection(GroupPlan.two(DistCollectionErasure.widePlan(plan), key, key2, measure))

  /**
   * Exact distinct count of one int, long, or string column. Nulls are skipped. An empty string
   * counts. Empty input, and a column of only nulls, return zero. This does not spill.
   */
  def countDistinctColumn(ordinal: Int)(using ev: A =:= WideRow): Long =
    WideFields.known(DistCollectionErasure.widePlan(plan)).foreach { fields =>
      val field = fields.lift(ordinal).getOrElse {
        throw new IllegalArgumentException(s"column $ordinal outside width ${fields.size}")
      }
      field.kind match
        case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Utf8 | ColumnKind.Date |
            ColumnKind.Timestamp | ColumnKind.Time =>
          ()
        case other => throw new IllegalArgumentException(s"distinct of $other is not supported")
    }
    DistCollection.service.countWideDistinct(DistCollectionErasure.widePlan(plan), ordinal)

  /**
   * Groups by one int, long, or string column and appends an exact distinct count of one int,
   * long, or string column. The four aggregates stay. The distinct column may differ from the
   * measure. A null key is dropped. A null distinct value is skipped. An empty string counts.
   */
  def groupDistinct(key: Int, measure: Int, distinct: Int)(using
      ev: A =:= WideRow,
  ): DistCollection[WideRow] =
    DistCollection(
      GroupPlan.distinct(DistCollectionErasure.widePlan(plan), key, None, measure, distinct),
    )

  /**
   * Groups by two columns and appends one exact distinct count. The measure and the null rules
   * match [[groupDistinct]].
   */
  def groupDistinct(key: Int, key2: Int, measure: Int, distinct: Int)(using
      ev: A =:= WideRow,
  ): DistCollection[WideRow] =
    DistCollection(
      GroupPlan.distinct(DistCollectionErasure.widePlan(plan), key, Some(key2), measure, distinct),
    )

  /** Appends the min of one other string. Count, min, and max stay. A null string is skipped. */
  def groupStringMin(key: Int, measure: Int, textMin: Int)(using
      ev: A =:= WideRow,
  ): DistCollection[WideRow] =
    DistCollection(
      GroupPlan.stringMin(DistCollectionErasure.widePlan(plan), key, measure, textMin, None),
    )

  /** [[groupStringMin]] with an exact distinct count appended after the second min. */
  def groupStringMin(key: Int, measure: Int, textMin: Int, distinct: Int)(using
      ev: A =:= WideRow,
  ): DistCollection[WideRow] =
    DistCollection(
      GroupPlan.stringMin(
        DistCollectionErasure.widePlan(plan),
        key,
        measure,
        textMin,
        Some(distinct),
      ),
    )

  /** Appends the sum of one other int or long. An average is that sum divided by the count. */
  def groupSum(key: Int, measure: Int, sum2: Int, distinct: Int)(using
      ev: A =:= WideRow,
  ): DistCollection[WideRow] =
    DistCollection(
      GroupPlan.sum(DistCollectionErasure.widePlan(plan), key, measure, sum2, distinct),
    )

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
      WideRel.map(DistCollectionErasure.widePlan(plan))(rel => Rel.Limit(rel, count, skip)),
    )

  /**
   * Sums one long column. A null slot contributes nothing. The total wraps. A columnar plan adds
   * that column with the existing long sum and does not decode the row.
   */
  def sumLongColumn(ordinal: Int)(using ev: A =:= WideRow): Long =
    DistCollection.service.sumWideLong(DistCollectionErasure.widePlan(plan), ordinal)

  /**
   * Minimum of one int column. A null slot is skipped. An empty column, or a column of only nulls,
   * returns zero. A columnar plan reads that column and does not decode the row.
   */
  def minIntColumn(ordinal: Int)(using ev: A =:= WideRow): Int =
    DistCollection.service.minWideInt(DistCollectionErasure.widePlan(plan), ordinal)

  /** Maximum of one int column. The empty rule matches [[minIntColumn]]. */
  def maxIntColumn(ordinal: Int)(using ev: A =:= WideRow): Int =
    DistCollection.service.maxWideInt(DistCollectionErasure.widePlan(plan), ordinal)

  /** Minimum of one long column. The empty rule matches [[minIntColumn]]. */
  def minLongColumn(ordinal: Int)(using ev: A =:= WideRow): Long =
    DistCollection.service.minWideLong(DistCollectionErasure.widePlan(plan), ordinal)

  /** Maximum of one long column. The empty rule matches [[minIntColumn]]. */
  def maxLongColumn(ordinal: Int)(using ev: A =:= WideRow): Long =
    DistCollection.service.maxWideLong(DistCollectionErasure.widePlan(plan), ordinal)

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
    DistCollection(
      TypedWindow.plan(DistCollectionErasure.widePlan(plan), partitions, keys, calls, frame),
    )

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
    DistCollection(Plan.PartitionByOp(DistCollectionErasure.kvPlan(plan), numPartitions))

  // --- Key-Value Transformations ---

  /**
   * Transformation: Extracts the keys from the elements in the collection. Returns a new
   * DistCollection representing the keys. Does not trigger computation.
   */
  def keys[K, V](using ev: A =:= (K, V)): DistCollection[K] =
    DistCollection(TypedKeyValue.keys(DistCollectionErasure.kvPlan(plan)))

  /**
   * Transformation: Extracts the values from the elements in the collection. Returns a new
   * DistCollection representing the values. Does not trigger computation.
   */
  def values[K, V](using ev: A =:= (K, V)): DistCollection[V] =
    DistCollection(TypedKeyValue.values(DistCollectionErasure.kvPlan(plan)))

  /**
   * Transformation: Applies a function to the values of the elements in the collection. Returns a
   * new DistCollection representing the result of the map. Does not trigger computation.
   */
  def mapValues[K, V, B](f: V => B)(using ev: A =:= (K, V)): DistCollection[(K, B)] =
    DistCollection(TypedKeyValue.mapValues(DistCollectionErasure.kvPlan(plan), f))

  /**
   * Maps the key of an `(Int, Int)` pair. A null key stays null and `f` is not called. The value
   * is unchanged. Generic [[map]] of an `(Int, Int)` pair is a
   * [[com.ewoodbury.scarlet.core.Plan.MapOp]] and lowers when the function declares
   * `Tuple2 => Tuple2`. This drops a hash partitioner, because the key changed: `partitionBy`,
   * then this map, then `countByKey` shuffles on the new key.
   */
  def mapIntKey(f: Int => Int)(using ev: A =:= (Int, Int)): DistCollection[(Int, Int)] =
    DistCollection(TypedKeyValue.mapIntKey(DistCollectionErasure.kvPlan(plan), f))

  /**
   * Transformation: Filters the elements of the collection by the keys. Returns a new
   * DistCollection representing the filtered result. Does not trigger computation.
   */
  def filterKeys[K, V](p: K => Boolean)(using ev: A =:= (K, V)): DistCollection[(K, V)] =
    DistCollection(TypedKeyValue.filterSlot(DistCollectionErasure.kvPlan(plan), ColumnPick.Key, p))

  /**
   * Transformation: Filters the elements of the collection by the values. Returns a new
   * DistCollection representing the filtered result. Does not trigger computation.
   */
  def filterValues[K, V](p: V => Boolean)(using ev: A =:= (K, V)): DistCollection[(K, V)] =
    DistCollection(
      TypedKeyValue.filterSlot(DistCollectionErasure.kvPlan(plan), ColumnPick.Value, p),
    )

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
    DistCollection(Plan.FlatMapValuesOp(DistCollectionErasure.kvPlan(plan), f))

  // --- Wide Transformations (require shuffles) ---

  /**
   * Transformation: Groups values by key, requiring a shuffle operation. A null key is dropped and
   * does not form a group. Returns a new DistCollection representing the grouped data. Does not
   * trigger computation.
   */
  def groupByKey[K, V](using ev: A =:= (K, V)): DistCollection[(K, Iterable[V])] =
    DistCollection(TypedAggregate.group(DistCollectionErasure.kvPlan(plan)))

  /**
   * Transformation: Counts rows per key, requiring a shuffle. A null key is dropped and does not
   * form a row. A null value is counted; the operator does not read it. Returns one `(key, count)`
   * pair per distinct key. The count is an `Int` and wraps on overflow, the same two's-complement
   * wrap `HashReduce` uses. Does not trigger computation.
   */
  def countByKey[K, V](using ev: A =:= (K, V)): DistCollection[(K, Int)] =
    DistCollection(TypedAggregate.count(DistCollectionErasure.kvPlan(plan)))

  /**
   * Counts and sums `(Int, Int)` values by key, requiring a shuffle. A null key is dropped. A null
   * value is counted and not added. The count is an `Int` and wraps. The sum is a `Long`. One
   * `(key, count, sum)` row per distinct key. Does not trigger computation.
   *
   * Generic `groupByKey.map` does not call this. The node is the witness, the way [[mapIntKey]]
   * is, and the planner does not inspect a grouped map.
   */
  def countSumByKey(using ev: A =:= (Int, Int)): DistCollection[(Int, Int, Long)] =
    DistCollection(TypedAggregate.countSum(DistCollectionErasure.kvPlan(plan)))

  /**
   * Minimum `(Int, Int)` value by key, requiring a shuffle. A null key is dropped. A null value is
   * skipped. A key whose values are all null emits no row. One `(key, value)` row per distinct key
   * that has a present value. Does not trigger computation.
   *
   * Generic `groupByKey.map` does not call this. The node is the witness, the way
   * [[countSumByKey]] is, and the planner does not inspect a grouped map.
   */
  def minByKey(using ev: A =:= (Int, Int)): DistCollection[(Int, Int)] =
    DistCollection(TypedAggregate.extremum(DistCollectionErasure.kvPlan(plan), minimum = true))

  /**
   * Maximum `(Int, Int)` value by key, requiring a shuffle. A null key is dropped. A null value is
   * skipped. A key whose values are all null emits no row. One `(key, value)` row per distinct key
   * that has a present value. Does not trigger computation.
   *
   * Generic `groupByKey.map` does not call this. The node is the witness, the way
   * [[countSumByKey]] is, and the planner does not inspect a grouped map.
   */
  def maxByKey(using ev: A =:= (Int, Int)): DistCollection[(Int, Int)] =
    DistCollection(TypedAggregate.extremum(DistCollectionErasure.kvPlan(plan), minimum = false))

  /**
   * Counts and sums `(Long, Long)` values by key, requiring a shuffle. A null key is dropped. A
   * null value is counted and not added. The count is an `Int` and wraps. The sum is a `Long`. One
   * `(key, count, sum)` row per distinct key. Does not trigger computation.
   *
   * Generic `groupByKey.map` does not call this. The node is the witness, the way [[mapIntKey]]
   * is, and the planner does not inspect a grouped map.
   */
  def countSumByLongKey(using ev: A =:= (Long, Long)): DistCollection[(Long, Int, Long)] =
    DistCollection(TypedAggregate.countSum(DistCollectionErasure.kvPlan(plan)))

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
    DistCollection(TypedAggregate.countSum(DistCollectionErasure.kvPlan(plan)))

  /**
   * Counts and sums `(Int, Long)` values by key, requiring a shuffle. A null key is dropped. A
   * null value is counted and not added. The count is an `Int` and wraps. The sum is a `Long`. One
   * `(key, count, sum)` row per distinct key. Does not trigger computation.
   *
   * Generic `groupByKey.map` does not call this. The node is the witness, the way [[mapIntKey]]
   * is, and the planner does not inspect a grouped map.
   */
  def countSumByIntLongKey(using ev: A =:= (Int, Long)): DistCollection[(Int, Int, Long)] =
    DistCollection(TypedAggregate.countSum(DistCollectionErasure.kvPlan(plan)))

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
    DistCollection(TypedAggregate.reduce(DistCollectionErasure.kvPlan(plan), op))

end DistCollection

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
   * The registered service. Skips the module load when a service is already installed, so a custom
   * service is never reached through a broken module.
   */
  private def service: ExecutionService = DistCollectionService.get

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
   * A lazy scan of `source`. Rows are read when an action runs, not when this collection is built.
   * The engine closes the scan on every exit. Projection and limit are pushed when the plan
   * allows.
   */
  def fromSource(source: TableSource): DistCollection[WideRow] =
    DistCollection(Plan.TableScan(source))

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
