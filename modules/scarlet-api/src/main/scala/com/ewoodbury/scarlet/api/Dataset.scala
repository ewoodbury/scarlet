package com.ewoodbury.scarlet.api

import scala.deriving.Mirror

import com.ewoodbury.scarlet.core.*

/**
 * A lazy, immutable collection. Operations build up a Plan, execution is deferred until an action
 * is called.
 *
 * This is the primary user-facing API for Scarlet, providing familiar transformation and action
 * operations for in-process data processing on a single node.
 *
 * @param plan
 *   The logical plan defining how to compute this collection.
 * @tparam A
 *   The type of elements in the collection.
 */
final class Dataset[A] private[scarlet] (private[scarlet] val plan: Plan[A])
    extends DatasetSorts[A],
      DatasetJoins[A],
      DatasetActions[A]:

  // --- Helper to view the plan ---
  override def toString: String = s"Dataset(plan = $plan)"

  override def equals(other: Any): Boolean = other match
    case that: Dataset[?] => plan == that.plan
    case _ => false

  override def hashCode: Int = plan.hashCode

  // --- Basic Transformations ---

  /**
   * Transformation: Applies a mapping function lazily. Returns a new Dataset representing the
   * result of the map. Does not trigger computation.
   */
  def map[B](f: A => B)(using input: ElemKind[A], output: ElemKind[B]): Dataset[B] =
    Dataset(ElemChain.map(this.plan, f).getOrElse(Plan.MapOp(this.plan, f)))

  /**
   * Transformation: Applies a filter predicate lazily. Returns a new Dataset representing the
   * filtered result. Does not trigger computation.
   */
  def filter(p: A => Boolean)(using ElemKind[A]): Dataset[A] =
    Dataset(ElemChain.filter(this.plan, p).getOrElse(Plan.FilterOp(this.plan, p)))

  /**
   * Filters one wide-row column against a constant. A null in that column is dropped. A compare
   * the closed set does not name stays on the row path.
   */
  private[scarlet] def filterColumn(ordinal: Int, compare: ColumnCompare)(using
      ev: A =:= Row,
  ): Dataset[Row] =
    Dataset(
      WideRel.map(DatasetErasure.widePlan(plan))(rel => Rel.Filter(rel, ordinal, compare)),
    )

  /**
   * Drops, reorders, or renames wide-row columns. This does not compute a new column. `spec` is
   * output order: each pair is a source ordinal and the output name.
   */
  private[scarlet] def projectColumns(spec: Vector[(Int, String)])(using
      ev: A =:= Row,
  ): Dataset[Row] =
    Dataset(
      WideRel.map(DatasetErasure.widePlan(plan))(rel =>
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
  private[scarlet] def compute(expr: ColumnExpr, name: String)(using ev: A =:= Row): Dataset[Row] =
    val fields = WideFields.known(DatasetErasure.widePlan(plan)).getOrElse {
      throw new IllegalArgumentException("a computed column needs known input columns")
    }
    val _ = ColumnExpr.checked(expr, fields, name)
    val kept = fields.zipWithIndex.map((f, o) => Expr.Col(o) -> f.name)
    Dataset(
      WideRel.map(DatasetErasure.widePlan(plan))(rel =>
        Rel.Project(rel, kept :+ (Expr.of(expr) -> name)),
      ),
    )

  /**
   * Groups by one int, long, or string column. A numeric measure emits count, sum, min, and max. A
   * string measure emits count, min, and max, and has no sum. A null key is dropped. A null
   * measure is counted and skipped by the other aggregates. One pass. This does not build value
   * lists.
   */
  private[scarlet] def groupColumns(key: Int, measure: Int)(using ev: A =:= Row): Dataset[Row] =
    Dataset(GroupPlan.one(DatasetErasure.widePlan(plan), key, measure))

  /**
   * Groups by each key and emits count, then one column per measure, in list order. A shape the
   * existing kernels already run stays on those kernels. A null key is dropped. First-seen key
   * order is the order of a shape those kernels do not run.
   */
  private[scarlet] def groupColumns(keys: Vector[Int], measures: Vector[Measure])(using
      ev: A =:= Row,
  ): Dataset[Row] =
    Dataset(GroupPlan.listed(DatasetErasure.widePlan(plan), keys, measures))

  /**
   * Groups by two columns, each an int, a long, or a string. A numeric measure emits count, sum,
   * min, and max. A string measure emits count, min, and max, and has no sum. A null in either key
   * is dropped. A null measure is counted and skipped by the other aggregates. This does not call
   * `groupByKey`.
   */
  private[scarlet] def groupColumns(key: Int, key2: Int, measure: Int)(using
      ev: A =:= Row,
  ): Dataset[Row] =
    Dataset(GroupPlan.two(DatasetErasure.widePlan(plan), key, key2, measure))

  /**
   * Exact distinct count of one int, long, or string column. Nulls are skipped. An empty string
   * counts. Empty input, and a column of only nulls, return zero. This does not spill.
   */
  private[scarlet] def countDistinctColumn(ordinal: Int)(using ev: A =:= Row): Long =
    WideFields.known(DatasetErasure.widePlan(plan)).foreach { fields =>
      val field = fields.lift(ordinal).getOrElse {
        throw new IllegalArgumentException(s"column $ordinal outside width ${fields.size}")
      }
      field.kind match
        case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Utf8 | ColumnKind.Date |
            ColumnKind.Timestamp | ColumnKind.Time | ColumnKind.Binary | ColumnKind.Uuid =>
          ()
        case other => throw new IllegalArgumentException(s"distinct of $other is not supported")
    }
    Dataset.service.countWideDistinct(DatasetErasure.widePlan(plan), ordinal)

  /**
   * Groups by one int, long, or string column and appends an exact distinct count of one int,
   * long, or string column. The four aggregates stay. The distinct column may differ from the
   * measure. A null key is dropped. A null distinct value is skipped. An empty string counts.
   */
  private[scarlet] def groupDistinct(key: Int, measure: Int, distinct: Int)(using
      ev: A =:= Row,
  ): Dataset[Row] =
    Dataset(
      GroupPlan.distinct(DatasetErasure.widePlan(plan), key, None, measure, distinct),
    )

  /**
   * Groups by two columns and appends one exact distinct count. The measure and the null rules
   * match [[groupDistinct]].
   */
  private[scarlet] def groupDistinct(key: Int, key2: Int, measure: Int, distinct: Int)(using
      ev: A =:= Row,
  ): Dataset[Row] =
    Dataset(
      GroupPlan.distinct(DatasetErasure.widePlan(plan), key, Some(key2), measure, distinct),
    )

  /** Appends the min of one other string. Count, min, and max stay. A null string is skipped. */
  private[scarlet] def groupStringMin(key: Int, measure: Int, textMin: Int)(using
      ev: A =:= Row,
  ): Dataset[Row] =
    Dataset(
      GroupPlan.stringMin(DatasetErasure.widePlan(plan), key, measure, textMin, None),
    )

  /** [[groupStringMin]] with an exact distinct count appended after the second min. */
  private[scarlet] def groupStringMin(key: Int, measure: Int, textMin: Int, distinct: Int)(using
      ev: A =:= Row,
  ): Dataset[Row] =
    Dataset(
      GroupPlan.stringMin(
        DatasetErasure.widePlan(plan),
        key,
        measure,
        textMin,
        Some(distinct),
      ),
    )

  /** Appends the sum of one other int or long. An average is that sum divided by the count. */
  private[scarlet] def groupSum(key: Int, measure: Int, sum2: Int, distinct: Int)(using
      ev: A =:= Row,
  ): Dataset[Row] =
    Dataset(
      GroupPlan.sum(DatasetErasure.widePlan(plan), key, measure, sum2, distinct),
    )

  /**
   * Keeps the first `count` rows in the child order. A negative count is refused. This is not
   * [[take]].
   */
  private[scarlet] def limitColumns(count: Int)(using ev: A =:= Row): Dataset[Row] =
    limitColumns(count, 0)

  /** Drops `skip` rows, then keeps `count`. A negative count or skip is refused. */
  private[scarlet] def limitColumns(count: Int, skip: Int)(using ev: A =:= Row): Dataset[Row] =
    require(count >= 0, "limit must not be negative")
    require(skip >= 0, "offset must not be negative")
    Dataset(
      WideRel.map(DatasetErasure.widePlan(plan))(rel => Rel.Limit(rel, count, skip)),
    )

  /**
   * Sums one long column. A null slot contributes nothing. The total wraps. A columnar plan adds
   * that column with the existing long sum and does not decode the row.
   */
  private[scarlet] def sumLongColumn(ordinal: Int)(using ev: A =:= Row): Long =
    Dataset.service.sumWideLong(DatasetErasure.widePlan(plan), ordinal)

  /**
   * Minimum of one int column. A null slot is skipped. An empty column, or a column of only nulls,
   * returns zero. A columnar plan reads that column and does not decode the row.
   */
  private[scarlet] def minIntColumn(ordinal: Int)(using ev: A =:= Row): Int =
    Dataset.service.minWideInt(DatasetErasure.widePlan(plan), ordinal)

  /** Maximum of one int column. The empty rule matches [[minIntColumn]]. */
  private[scarlet] def maxIntColumn(ordinal: Int)(using ev: A =:= Row): Int =
    Dataset.service.maxWideInt(DatasetErasure.widePlan(plan), ordinal)

  /** Minimum of one long column. The empty rule matches [[minIntColumn]]. */
  private[scarlet] def minLongColumn(ordinal: Int)(using ev: A =:= Row): Long =
    Dataset.service.minWideLong(DatasetErasure.widePlan(plan), ordinal)

  /** Maximum of one long column. The empty rule matches [[minIntColumn]]. */
  private[scarlet] def maxLongColumn(ordinal: Int)(using ev: A =:= Row): Long =
    Dataset.service.maxWideLong(DatasetErasure.widePlan(plan), ordinal)

  /**
   * Filters strings contained in a literal list. Lists of one to eight non-null strings are
   * recognized by the columnar planner and compared as dictionary codes. Other list sizes and
   * lists containing null use the scalar predicate path.
   */
  private[scarlet] def filterStringIn(values: String*)(using ev: A =:= String): Dataset[A] =
    filterStringLiterals(values.toVector)

  private def filterStringLiterals(values: Vector[String])(using
      ev: A =:= String,
  ): Dataset[A] =
    val predicate = new DictionaryStringPredicate[A](values, ev)
    Dataset(Plan.FilterOp(this.plan, predicate))

  /**
   * Transformation: Applies a flatMap function lazily. Returns a new Dataset representing the
   * result of the flatMap. Does not trigger computation.
   */
  def flatMap[B](f: A => IterableOnce[B]): Dataset[B] =
    Dataset(Plan.FlatMapOp(this.plan, f))

  /**
   * Transformation: Applies a function to each partition as an iterator-in/iterator-out
   * transformation. Returns a new Dataset representing the result. Does not trigger computation.
   */
  private[scarlet] def mapPartitions[B](f: Iterator[A] => Iterator[B]): Dataset[B] =
    Dataset(Plan.MapPartitionsOp(this.plan, f))

  /**
   * Transformation: Returns a new Dataset with one copy of each element. A value that appears in
   * two partitions is kept once. Does not trigger computation.
   */
  def distinct(): Dataset[A] =
    Dataset(TypedDistinct.plan(this.plan))

  /**
   * Transformation: Returns a new Dataset with the elements of two collections. Does not trigger
   * computation.
   */
  def union(other: Dataset[A]): Dataset[A] =
    Dataset(TypedSet.union(this.plan, other.plan))

  /**
   * Transformation: Returns a new Dataset with left rows that also appear in `other`. Distinct
   * keeps the first copy. `all` keeps one copy per matching pair. A null cell compares equal. Does
   * not trigger computation.
   */
  def intersect(other: Dataset[A], all: Boolean = false): Dataset[A] =
    Dataset(TypedSet.intersect(this.plan, other.plan, all))

  /**
   * Transformation: Returns a new Dataset with left rows that do not appear in `other`. Distinct
   * keeps the first copy. `all` subtracts multiplicities. A null cell compares equal. Does not
   * trigger computation.
   */
  def except(other: Dataset[A], all: Boolean = false): Dataset[A] =
    Dataset(TypedSet.except(this.plan, other.plan, all))

  /** Appends one window column per call. Partition keys, then order keys, then the frame. */
  private[scarlet] def windowColumns(
      partitions: Vector[Int],
      keys: Vector[SortKey],
      calls: Vector[WindowCall],
  )(using ev: A =:= Row): Dataset[Row] =
    windowColumns(partitions, keys, calls, WindowFrame.default(keys))

  private[scarlet] def windowColumns(
      partitions: Vector[Int],
      keys: Vector[SortKey],
      calls: Vector[WindowCall],
      frame: WindowFrame,
  )(using ev: A =:= Row): Dataset[Row] =
    Dataset(
      TypedWindow.plan(DatasetErasure.widePlan(plan), partitions, keys, calls, frame),
    )

  /**
   * Transformation: Rebalances data across exactly `numPartitions` partitions (shuffle-based).
   * Returns a new Dataset. Does not trigger computation.
   */
  private[scarlet] def repartition(numPartitions: Int): Dataset[A] =
    Dataset(Plan.RepartitionOp(this.plan, numPartitions))

  /**
   * Transformation: Coalesces data into `numPartitions` partitions. Currently implemented via a
   * shuffle for simplicity. Returns a new Dataset. Does not trigger computation.
   */
  private[scarlet] def coalesce(numPartitions: Int): Dataset[A] =
    Dataset(Plan.CoalesceOp(this.plan, numPartitions))

  /**
   * Transformation: Explicitly partitions a key-value dataset by key using the runtime's
   * configured partitioner into `numPartitions` partitions.
   */
  private[scarlet] def partitionBy[K, V](numPartitions: Int)(using
      ev: A =:= (K, V),
  ): Dataset[(K, V)] =
    Dataset(Plan.PartitionByOp(DatasetErasure.kvPlan(plan), numPartitions))

  // --- Key-Value Transformations ---

  /**
   * Transformation: Extracts the keys from the elements in the collection. Returns a new Dataset
   * representing the keys. Does not trigger computation.
   */
  private[scarlet] def keys[K, V](using ev: A =:= (K, V)): Dataset[K] =
    Dataset(TypedKeyValue.keys(DatasetErasure.kvPlan(plan)))

  /**
   * Transformation: Extracts the values from the elements in the collection. Returns a new Dataset
   * representing the values. Does not trigger computation.
   */
  private[scarlet] def values[K, V](using ev: A =:= (K, V)): Dataset[V] =
    Dataset(TypedKeyValue.values(DatasetErasure.kvPlan(plan)))

  /**
   * Transformation: Applies a function to the values of the elements in the collection. Returns a
   * new Dataset representing the result of the map. Does not trigger computation.
   */
  private[scarlet] def mapValues[K, V, B](f: V => B)(using ev: A =:= (K, V)): Dataset[(K, B)] =
    Dataset(TypedKeyValue.mapValues(DatasetErasure.kvPlan(plan), f))

  /**
   * Maps the key of an `(Int, Int)` pair. A null key stays null and `f` is not called. The value
   * is unchanged. Generic [[map]] of an `(Int, Int)` pair is a
   * [[com.ewoodbury.scarlet.core.Plan.MapOp]] and lowers when the function declares
   * `Tuple2 => Tuple2`. This drops a hash partitioner, because the key changed: `partitionBy`,
   * then this map, then `countByKey` shuffles on the new key.
   */
  private[scarlet] def mapIntKey(f: Int => Int)(using ev: A =:= (Int, Int)): Dataset[(Int, Int)] =
    Dataset(TypedKeyValue.mapIntKey(DatasetErasure.kvPlan(plan), f))

  /**
   * Transformation: Filters the elements of the collection by the keys. Returns a new Dataset
   * representing the filtered result. Does not trigger computation.
   */
  private[scarlet] def filterKeys[K, V](p: K => Boolean)(using ev: A =:= (K, V)): Dataset[(K, V)] =
    Dataset(TypedKeyValue.filterSlot(DatasetErasure.kvPlan(plan), ColumnPick.Key, p))

  /**
   * Transformation: Filters the elements of the collection by the values. Returns a new Dataset
   * representing the filtered result. Does not trigger computation.
   */
  private[scarlet] def filterValues[K, V](
      p: V => Boolean,
  )(using ev: A =:= (K, V)): Dataset[(K, V)] =
    Dataset(
      TypedKeyValue.filterSlot(DatasetErasure.kvPlan(plan), ColumnPick.Value, p),
    )

  /**
   * Filters an int join result by its key. This explicit form can filter the three join columns
   * without constructing a `(Int, (Int, Int))` tuple for each row. A general `filter` reads that
   * tuple. On an int inner join it is columnar and drops a null component without calling the
   * predicate. An outer join stays on the row path.
   */
  private[scarlet] def filterJoinKey(p: Int => Boolean)(using
      ev: A =:= (Int, (Int, Int)),
  ): Dataset[A] =
    filterJoinColumn(p, IntJoinTriplePredicate.Slot.Key)

  /** Filters an int join result by the left value without constructing a row tuple. */
  private[scarlet] def filterJoinLeft(p: Int => Boolean)(using
      ev: A =:= (Int, (Int, Int)),
  ): Dataset[A] =
    filterJoinColumn(p, IntJoinTriplePredicate.Slot.LeftValue)

  /** Filters an int join result by the right value without constructing a row tuple. */
  private[scarlet] def filterJoinRight(p: Int => Boolean)(using
      ev: A =:= (Int, (Int, Int)),
  ): Dataset[A] =
    filterJoinColumn(p, IntJoinTriplePredicate.Slot.RightValue)

  private def filterJoinColumn(
      predicate: Int => Boolean,
      slot: IntJoinTriplePredicate.Slot,
  )(using ev: A =:= (Int, (Int, Int))): Dataset[A] =
    val triplePredicate = new IntJoinTriplePredicate[A]:
      val selectedSlot: IntJoinTriplePredicate.Slot = slot
      def keep(value: Int): Boolean = predicate(value)
      def apply(value: A): Boolean =
        val (key, (left, right)) = ev(value)
        selectedSlot match
          case IntJoinTriplePredicate.Slot.Key => keep(key)
          case IntJoinTriplePredicate.Slot.LeftValue => keep(left)
          case IntJoinTriplePredicate.Slot.RightValue => keep(right)
    Dataset(Plan.FilterOp(plan, triplePredicate))

  /**
   * Transformation: Applies a function to the values of the elements in the collection. Returns a
   * new Dataset representing the result of the flatMap. Does not trigger computation.
   */
  private[scarlet] def flatMapValues[K, V, B](f: V => IterableOnce[B])(using
      ev: A =:= (K, V),
  ): Dataset[(K, B)] =
    Dataset(Plan.FlatMapValuesOp(DatasetErasure.kvPlan(plan), f))

  // --- Wide Transformations (require shuffles) ---

  /**
   * Transformation: Groups values by key, requiring a shuffle operation. A null key is dropped and
   * does not form a group. Returns a new Dataset representing the grouped data. Does not trigger
   * computation.
   */
  private[scarlet] def groupByKey[K, V](using ev: A =:= (K, V)): Dataset[(K, Iterable[V])] =
    Dataset(TypedAggregate.group(DatasetErasure.kvPlan(plan)))

  /**
   * Transformation: Counts rows per key, requiring a shuffle. A null key is dropped and does not
   * form a row. A null value is counted; the operator does not read it. Returns one `(key, count)`
   * pair per distinct key. The count is an `Int` and wraps on overflow, the same two's-complement
   * wrap `HashReduce` uses. Does not trigger computation.
   */
  private[scarlet] def countByKey[K, V](using ev: A =:= (K, V)): Dataset[(K, Int)] =
    Dataset(TypedAggregate.count(DatasetErasure.kvPlan(plan)))

  /**
   * Counts and sums `(Int, Int)` values by key, requiring a shuffle. A null key is dropped. A null
   * value is counted and not added. The count is an `Int` and wraps. The sum is a `Long`. One
   * `(key, count, sum)` row per distinct key. Does not trigger computation.
   *
   * Generic `groupByKey.map` does not call this. The node is the witness, the way [[mapIntKey]]
   * is, and the planner does not inspect a grouped map.
   */
  private[scarlet] def countSumByKey(using ev: A =:= (Int, Int)): Dataset[(Int, Int, Long)] =
    Dataset(TypedAggregate.countSum(DatasetErasure.kvPlan(plan)))

  /**
   * Minimum `(Int, Int)` value by key, requiring a shuffle. A null key is dropped. A null value is
   * skipped. A key whose values are all null emits no row. One `(key, value)` row per distinct key
   * that has a present value. Does not trigger computation.
   *
   * Generic `groupByKey.map` does not call this. The node is the witness, the way
   * [[countSumByKey]] is, and the planner does not inspect a grouped map.
   */
  private[scarlet] def minByKey(using ev: A =:= (Int, Int)): Dataset[(Int, Int)] =
    Dataset(TypedAggregate.extremum(DatasetErasure.kvPlan(plan), minimum = true))

  /**
   * Maximum `(Int, Int)` value by key, requiring a shuffle. A null key is dropped. A null value is
   * skipped. A key whose values are all null emits no row. One `(key, value)` row per distinct key
   * that has a present value. Does not trigger computation.
   *
   * Generic `groupByKey.map` does not call this. The node is the witness, the way
   * [[countSumByKey]] is, and the planner does not inspect a grouped map.
   */
  private[scarlet] def maxByKey(using ev: A =:= (Int, Int)): Dataset[(Int, Int)] =
    Dataset(TypedAggregate.extremum(DatasetErasure.kvPlan(plan), minimum = false))

  /**
   * Counts and sums `(Long, Long)` values by key, requiring a shuffle. A null key is dropped. A
   * null value is counted and not added. The count is an `Int` and wraps. The sum is a `Long`. One
   * `(key, count, sum)` row per distinct key. Does not trigger computation.
   *
   * Generic `groupByKey.map` does not call this. The node is the witness, the way [[mapIntKey]]
   * is, and the planner does not inspect a grouped map.
   */
  private[scarlet] def countSumByLongKey(using
      ev: A =:= (Long, Long),
  ): Dataset[(Long, Int, Long)] =
    Dataset(TypedAggregate.countSum(DatasetErasure.kvPlan(plan)))

  /**
   * Counts and sums `(String, Int)` values by key, requiring a shuffle. A null key is dropped. An
   * empty string is a present key. A null value is counted and not added. The count is an `Int`
   * and wraps. The sum is a `Long`. One `(key, count, sum)` row per distinct key. Does not trigger
   * computation.
   *
   * Generic `groupByKey.map` does not call this. The node is the witness, the way [[mapIntKey]]
   * is, and the planner does not inspect a grouped map.
   */
  private[scarlet] def countSumByStringKey(using
      ev: A =:= (String, Int),
  ): Dataset[(String, Int, Long)] =
    Dataset(TypedAggregate.countSum(DatasetErasure.kvPlan(plan)))

  /**
   * Counts and sums `(Int, Long)` values by key, requiring a shuffle. A null key is dropped. A
   * null value is counted and not added. The count is an `Int` and wraps. The sum is a `Long`. One
   * `(key, count, sum)` row per distinct key. Does not trigger computation.
   *
   * Generic `groupByKey.map` does not call this. The node is the witness, the way [[mapIntKey]]
   * is, and the planner does not inspect a grouped map.
   */
  private[scarlet] def countSumByIntLongKey(using
      ev: A =:= (Int, Long),
  ): Dataset[(Int, Int, Long)] =
    Dataset(TypedAggregate.countSum(DatasetErasure.kvPlan(plan)))

  /**
   * Transformation: Reduces values by key using the provided function, requiring a shuffle
   * operation. Returns a new Dataset representing the reduced data. Does not trigger computation.
   *
   * `op` must be associative and commutative. Scarlet may combine values within each mapper
   * partition before the shuffle and again after; applying `op` in a different grouping must not
   * change the result. A null key is dropped and is not reduced.
   */
  def reduceByKey[K, V](using
      ev: A =:= (K, V),
  )(op: (V, V) => V): Dataset[(K, V)] =
    Dataset(TypedAggregate.reduce(DatasetErasure.kvPlan(plan), op))

end Dataset

// Companion object for creating a Dataset from a source
object Dataset:

  /**
   * Sum of an `Int` or `Long` column as a `Long`, a `Double` column as a `Double`, or a `Float`
   * column as a `Float`.
   */
  private[scarlet] trait SumOf[A, R]:
    def apply(plan: Plan[A]): R

  private[scarlet] object SumOf:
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
  private def service: ExecutionService = DatasetService.get

  /**
   * Creates a Dataset from an existing Iterable data source, splitting it into exactly
   * `numPartitions` partitions. Records are distributed deterministically: input order is
   * preserved within each partition, and earlier records land in earlier partitions. Empty inputs
   * produce exactly `numPartitions` empty partitions.
   *
   * @param data
   *   The source data.
   * @param numPartitions
   *   The desired number of partitions; must be positive.
   * @return
   *   A new Dataset.
   */
  /**
   * Wraps a plan. Callers outside `com.ewoodbury.scarlet` build datasets with [[from]] and the
   * typed factories, not from a plan.
   */
  private[scarlet] def apply[A](plan: Plan[A]): Dataset[A] =
    new Dataset(plan)

  /** Like [[apply]] with one partition, the same default the readers use. */
  def from[A](data: Iterable[A]): Dataset[A] =
    apply(data, 1)

  private[scarlet] def apply[A](data: Iterable[A], numPartitions: Int): Dataset[A] =
    DatasetSource.fromIterable(data, numPartitions)

  /**
   * Partitions a primitive `Int` array. Each partition is an
   * [[com.ewoodbury.scarlet.core.IntArrays]] copy of its range. The caller's array is not
   * retained, and the partition array is not publicly mutable.
   */
  /** Like [[ofInts]] with one partition, the same default the readers use. */
  def ofInts(values: Array[Int]): Dataset[Int] =
    ofInts(values, 1)

  private[scarlet] def ofInts(values: Array[Int], numPartitions: Int): Dataset[Int] =
    DatasetSource.ofInts(values, numPartitions)

  /**
   * Partitions a primitive `Long` array. Each partition is a
   * [[com.ewoodbury.scarlet.core.LongArrays]] copy of its range. The caller's array is not
   * retained, and the partition array is not publicly mutable.
   */
  /** Like [[ofLongs]] with one partition. */
  def ofLongs(values: Array[Long]): Dataset[Long] =
    ofLongs(values, 1)

  private[scarlet] def ofLongs(values: Array[Long], numPartitions: Int): Dataset[Long] =
    DatasetSource.ofLongs(values, numPartitions)

  /**
   * Partitions a primitive `Boolean` array. Each partition is a
   * [[com.ewoodbury.scarlet.core.BoolArrays]] copy of its range. The caller's array is not
   * retained, and the partition array is not publicly mutable.
   */
  /** Like [[ofBools]] with one partition. */
  def ofBools(values: Array[Boolean]): Dataset[Boolean] =
    ofBools(values, 1)

  private[scarlet] def ofBools(values: Array[Boolean], numPartitions: Int): Dataset[Boolean] =
    DatasetSource.ofBools(values, numPartitions)

  /**
   * Partitions a `String` array. Each partition is a [[com.ewoodbury.scarlet.core.StringArrays]]
   * copy of its range. The caller's array is not retained, and the partition array is not publicly
   * mutable. An empty array keeps the string source. [[apply]] on an `Iterable[String]` does not.
   */
  /** Like [[ofStrings]] with one partition. */
  def ofStrings(values: Array[String]): Dataset[String] =
    ofStrings(values, 1)

  private[scarlet] def ofStrings(values: Array[String], numPartitions: Int): Dataset[String] =
    DatasetSource.ofStrings(values, numPartitions)

  /**
   * Partitions a primitive `Double` array. Each partition is a
   * [[com.ewoodbury.scarlet.core.DoubleArrays]] copy of its range. The caller's array is not
   * retained, and the partition array is not publicly mutable.
   */
  /** Like [[ofDoubles]] with one partition. */
  def ofDoubles(values: Array[Double]): Dataset[Double] =
    ofDoubles(values, 1)

  private[scarlet] def ofDoubles(values: Array[Double], numPartitions: Int): Dataset[Double] =
    DatasetSource.ofDoubles(values, numPartitions)

  /**
   * Partitions a primitive `Float` array. Each partition is a
   * [[com.ewoodbury.scarlet.core.FloatArrays]] copy of its range. The caller's array is not
   * retained, and the partition array is not publicly mutable.
   */
  /** Like [[ofFloats]] with one partition. */
  def ofFloats(values: Array[Float]): Dataset[Float] =
    ofFloats(values, 1)

  private[scarlet] def ofFloats(values: Array[Float], numPartitions: Int): Dataset[Float] =
    DatasetSource.ofFloats(values, numPartitions)

  /**
   * Partitions primitive `(Int, Int)` keys and values. Each partition is an
   * [[com.ewoodbury.scarlet.core.IntPairArrays]] copy of its range and does not expose those
   * arrays.
   */
  /** Like [[ofIntPairs]] with one partition. */
  def ofIntPairs(keys: Array[Int], values: Array[Int]): Dataset[(Int, Int)] =
    ofIntPairs(keys, values, 1)

  private[scarlet] def ofIntPairs(
      keys: Array[Int],
      values: Array[Int],
      numPartitions: Int,
  ): Dataset[(Int, Int)] =
    DatasetSource.ofIntPairs(keys, values, numPartitions)

  /**
   * A table of case-class values. Columns are the fields of `A`, in declaration order, including
   * when `values` is empty. `Option` fields are nullable. A null collection is refused. A null
   * element is refused. A null anywhere else, or a field type this bridge does not map, is refused
   * and the message names the field.
   */
  inline def fromRecords[A <: Product](
      values: Iterable[A],
  )(using Mirror.ProductOf[A]): Dataset[Row] =
    Products.fromRecords(values)

  /**
   * A table built from copying [[Column]] factories, in one partition. Each partition is a slice
   * of the same schema, including an empty slice. The caller's arrays are copied and are not
   * retained.
   */
  def fromColumns(columns: Vector[Column]): Dataset[Row] =
    fromColumns(columns, 1)

  private[scarlet] def fromColumns(columns: Vector[Column], numPartitions: Int): Dataset[Row] =
    ofColumns(columns.map(_.input), numPartitions)

  /** Like [[fromColumns]] with one partition. In-package code may pass [[WideInput]] directly. */
  private[scarlet] def ofColumns(inputs: Vector[WideInput]): Dataset[Row] =
    ofColumns(inputs, 1)

  private[scarlet] def ofColumns(inputs: Vector[WideInput], numPartitions: Int): Dataset[Row] =
    DatasetSource.ofColumns(inputs, numPartitions)

  /**
   * A lazy scan of `source`. Rows are read when an action runs, not when this collection is built.
   * The engine closes the scan on every exit. Projection and limit are pushed when the plan
   * allows.
   */
  def fromSource(source: TableSource): Dataset[Row] =
    Dataset(Plan.TableScan(source))

  /**
   * Partitions primitive `(Long, Long)` keys and values. Each partition is a
   * [[com.ewoodbury.scarlet.core.LongPairArrays]] copy of its range and does not expose those
   * arrays. An empty pair of arrays keeps the long-pair source.
   */
  /** Like [[ofLongPairs]] with one partition. */
  def ofLongPairs(keys: Array[Long], values: Array[Long]): Dataset[(Long, Long)] =
    ofLongPairs(keys, values, 1)

  private[scarlet] def ofLongPairs(
      keys: Array[Long],
      values: Array[Long],
      numPartitions: Int,
  ): Dataset[(Long, Long)] =
    DatasetSource.ofLongPairs(keys, values, numPartitions)

end Dataset
