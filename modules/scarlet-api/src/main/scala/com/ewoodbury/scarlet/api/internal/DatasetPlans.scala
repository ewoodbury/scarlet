package com.ewoodbury.scarlet.api.internal

import com.ewoodbury.scarlet.api.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * Plan access, column kernels, and partition-aware factories. These stay off `Dataset` and
 * `Dataset$` so internal types are not part of the public bytecode.
 */
private[scarlet] object DatasetPlans:

  def apply[A](plan: Plan[A]): Dataset[A] = DatasetHandles.make(plan)

  private def retained[A, B](dataset: Dataset[A])(body: => B): B =
    RetainedQueryOptions.find(DatasetHandles.plan(dataset)) match
      case Some(bound) => QueryOptions.using(bound)(body)
      case None => body

  def fromIterable[A](data: Iterable[A], numPartitions: Int): Dataset[A] =
    DatasetSource.fromIterable(data, numPartitions)

  def ofInts(values: Array[Int], numPartitions: Int): Dataset[Int] =
    DatasetSource.ofInts(values, numPartitions)

  def ofLongs(values: Array[Long], numPartitions: Int): Dataset[Long] =
    DatasetSource.ofLongs(values, numPartitions)

  def ofBools(values: Array[Boolean], numPartitions: Int): Dataset[Boolean] =
    DatasetSource.ofBools(values, numPartitions)

  def ofStrings(values: Array[String], numPartitions: Int): Dataset[String] =
    DatasetSource.ofStrings(values, numPartitions)

  def ofDoubles(values: Array[Double], numPartitions: Int): Dataset[Double] =
    DatasetSource.ofDoubles(values, numPartitions)

  def ofFloats(values: Array[Float], numPartitions: Int): Dataset[Float] =
    DatasetSource.ofFloats(values, numPartitions)

  def ofIntPairs(keys: Array[Int], values: Array[Int], numPartitions: Int): Dataset[(Int, Int)] =
    DatasetSource.ofIntPairs(keys, values, numPartitions)

  def ofLongPairs(
      keys: Array[Long],
      values: Array[Long],
      numPartitions: Int,
  ): Dataset[(Long, Long)] =
    DatasetSource.ofLongPairs(keys, values, numPartitions)

  def ofColumns(inputs: Vector[WideInput]): Dataset[Row] = ofColumns(inputs, 1)

  def ofColumns(inputs: Vector[WideInput], numPartitions: Int): Dataset[Row] =
    DatasetSource.ofColumns(inputs, numPartitions)

  extension [A](dataset: Dataset[A])
    /** The logical plan. Visible to Scarlet code, not as a member of [[Dataset]]. */
    def plan: Plan[A] = DatasetHandles.plan(dataset)

    /**
     * Filters one wide-row column against a constant. A null in that column is dropped. A compare
     * the closed set does not name stays on the row path.
     */
    def filterColumn(ordinal: Int, compare: ColumnCompare)(using
        ev: A =:= Row,
    ): Dataset[Row] =
      DatasetPlans(
        WideRel.map(DatasetErasure.widePlan(DatasetPlans.plan(dataset)))(rel =>
          Rel.Filter(rel, ordinal, compare),
        ),
      )

    /**
     * Drops, reorders, or renames wide-row columns. This does not compute a new column. `spec` is
     * output order: each pair is a source ordinal and the output name.
     */
    def projectColumns(spec: Vector[(Int, String)])(using
        ev: A =:= Row,
    ): Dataset[Row] =
      DatasetPlans(
        WideRel.map(DatasetErasure.widePlan(DatasetPlans.plan(dataset)))(rel =>
          Rel.Project(rel, spec.map((o, name) => Expr.Col(o) -> name)),
        ),
      )

    /**
     * Appends one computed column. Arithmetic uses the wider input: double, then float, then long,
     * then int. A decimal add, subtract, or multiply stays exact. An int beside a decimal is
     * `decimal(10, 0)`, and a long is `decimal(18, 0)`. A decimal beside a float widens to double.
     * A decimal divide stores 18 digits at a scale from 4 through 8 and rounds half away from
     * zero. A compare yields bool. Null in an input yields null. Divide refuses a present zero.
     * `length` of a string is an int. Other string expressions are not in this set. The input
     * columns must be known.
     */
    def compute(expr: ColumnExpr, name: String)(using ev: A =:= Row): Dataset[Row] =
      val fields =
        WideFields.known(DatasetErasure.widePlan(DatasetPlans.plan(dataset))).getOrElse {
          throw new IllegalArgumentException("a computed column needs known input columns")
        }
      val _ = ColumnExpr.checked(expr, fields, name)
      val kept = fields.zipWithIndex.map((f, o) => Expr.Col(o) -> f.name)
      DatasetPlans(
        WideRel.map(DatasetErasure.widePlan(DatasetPlans.plan(dataset)))(rel =>
          Rel.Project(rel, kept :+ (Expr.of(expr) -> name)),
        ),
      )

    /**
     * Groups by one int, long, or string column. A numeric measure emits count, sum, min, and max.
     * A string measure emits count, min, and max, and has no sum. A null key is dropped. A null
     * measure is counted and skipped by the other aggregates. One pass. This does not build value
     * lists.
     */
    def groupColumns(key: Int, measure: Int)(using ev: A =:= Row): Dataset[Row] =
      DatasetPlans(
        GroupPlan.one(DatasetErasure.widePlan(DatasetPlans.plan(dataset)), key, measure),
      )

    /**
     * Groups by each key and emits count, then one column per measure, in list order. A shape the
     * existing kernels already run stays on those kernels. A null key is dropped. First-seen key
     * order is the order of a shape those kernels do not run.
     */
    def groupColumns(keys: Vector[Int], measures: Vector[Measure])(using
        ev: A =:= Row,
    ): Dataset[Row] =
      DatasetPlans(
        GroupPlan.listed(DatasetErasure.widePlan(DatasetPlans.plan(dataset)), keys, measures),
      )

    /**
     * Groups by two columns, each an int, a long, or a string. A numeric measure emits count, sum,
     * min, and max. A string measure emits count, min, and max, and has no sum. A null in either
     * key is dropped. A null measure is counted and skipped by the other aggregates. This does not
     * call `groupByKey`.
     */
    def groupColumns(key: Int, key2: Int, measure: Int)(using
        ev: A =:= Row,
    ): Dataset[Row] =
      DatasetPlans(
        GroupPlan.two(DatasetErasure.widePlan(DatasetPlans.plan(dataset)), key, key2, measure),
      )

    /**
     * Exact distinct count of one int, long, or string column. Nulls are skipped. An empty string
     * counts. Empty input, and a column of only nulls, return zero. This does not spill.
     */
    def countDistinctColumn(ordinal: Int)(using ev: A =:= Row): Long =
      WideFields.known(DatasetErasure.widePlan(DatasetPlans.plan(dataset))).foreach { fields =>
        val field = fields.lift(ordinal).getOrElse {
          throw new IllegalArgumentException(s"column $ordinal outside width ${fields.size}")
        }
        field.kind match
          case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Utf8 | ColumnKind.Date |
              ColumnKind.Timestamp | ColumnKind.Time | ColumnKind.Binary | ColumnKind.Uuid =>
            ()
          case other => throw new IllegalArgumentException(s"distinct of $other is not supported")
      }
      DatasetService.get.countWideDistinct(
        DatasetErasure.widePlan(DatasetPlans.plan(dataset)),
        ordinal,
      )

    /**
     * Groups by one int, long, or string column and appends an exact distinct count of one int,
     * long, or string column. The four aggregates stay. The distinct column may differ from the
     * measure. A null key is dropped. A null distinct value is skipped. An empty string counts.
     */
    def groupDistinct(key: Int, measure: Int, distinct: Int)(using
        ev: A =:= Row,
    ): Dataset[Row] =
      DatasetPlans(
        GroupPlan.distinct(
          DatasetErasure.widePlan(DatasetPlans.plan(dataset)),
          key,
          None,
          measure,
          distinct,
        ),
      )

    /**
     * Groups by two columns and appends one exact distinct count. The measure and the null rules
     * match [[groupDistinct]].
     */
    def groupDistinct(key: Int, key2: Int, measure: Int, distinct: Int)(using
        ev: A =:= Row,
    ): Dataset[Row] =
      DatasetPlans(
        GroupPlan.distinct(
          DatasetErasure.widePlan(DatasetPlans.plan(dataset)),
          key,
          Some(key2),
          measure,
          distinct,
        ),
      )

    /** Appends the min of one other string. Count, min, and max stay. A null string is skipped. */
    def groupStringMin(key: Int, measure: Int, textMin: Int)(using
        ev: A =:= Row,
    ): Dataset[Row] =
      DatasetPlans(
        GroupPlan.stringMin(
          DatasetErasure.widePlan(DatasetPlans.plan(dataset)),
          key,
          measure,
          textMin,
          None,
        ),
      )

    /** [[groupStringMin]] with an exact distinct count appended after the second min. */
    def groupStringMin(key: Int, measure: Int, textMin: Int, distinct: Int)(using
        ev: A =:= Row,
    ): Dataset[Row] =
      DatasetPlans(
        GroupPlan.stringMin(
          DatasetErasure.widePlan(DatasetPlans.plan(dataset)),
          key,
          measure,
          textMin,
          Some(distinct),
        ),
      )

    /** Appends the sum of one other int or long. An average is that sum divided by the count. */
    def groupSum(key: Int, measure: Int, sum2: Int, distinct: Int)(using
        ev: A =:= Row,
    ): Dataset[Row] =
      DatasetPlans(
        GroupPlan.sum(
          DatasetErasure.widePlan(DatasetPlans.plan(dataset)),
          key,
          measure,
          sum2,
          distinct,
        ),
      )

    /**
     * Keeps the first `count` rows in the child order. A negative count is refused. This is not
     * [[take]].
     */
    def limitColumns(count: Int)(using ev: A =:= Row): Dataset[Row] =
      dataset.limitColumns(count, 0)

    /** Drops `skip` rows, then keeps `count`. A negative count or skip is refused. */
    def limitColumns(count: Int, skip: Int)(using ev: A =:= Row): Dataset[Row] =
      require(count >= 0, "limit must not be negative")
      require(skip >= 0, "offset must not be negative")
      DatasetPlans(
        WideRel.map(DatasetErasure.widePlan(DatasetPlans.plan(dataset)))(rel =>
          Rel.Limit(rel, count, skip),
        ),
      )

    /**
     * Sums one long column. A null slot contributes nothing. The total wraps. A columnar plan adds
     * that column with the existing long sum and does not decode the row.
     */
    def sumLongColumn(ordinal: Int)(using ev: A =:= Row): Long =
      DatasetService.get.sumWideLong(DatasetErasure.widePlan(DatasetPlans.plan(dataset)), ordinal)

    /**
     * Minimum of one int column. A null slot is skipped. An empty column, or a column of only
     * nulls, returns zero. A columnar plan reads that column and does not decode the row.
     */
    def minIntColumn(ordinal: Int)(using ev: A =:= Row): Int =
      DatasetService.get.minWideInt(DatasetErasure.widePlan(DatasetPlans.plan(dataset)), ordinal)

    /** Maximum of one int column. The empty rule matches [[minIntColumn]]. */
    def maxIntColumn(ordinal: Int)(using ev: A =:= Row): Int =
      DatasetService.get.maxWideInt(DatasetErasure.widePlan(DatasetPlans.plan(dataset)), ordinal)

    /** Minimum of one long column. The empty rule matches [[minIntColumn]]. */
    def minLongColumn(ordinal: Int)(using ev: A =:= Row): Long =
      DatasetService.get.minWideLong(DatasetErasure.widePlan(DatasetPlans.plan(dataset)), ordinal)

    /** Maximum of one long column. The empty rule matches [[minIntColumn]]. */
    def maxLongColumn(ordinal: Int)(using ev: A =:= Row): Long =
      DatasetService.get.maxWideLong(DatasetErasure.widePlan(DatasetPlans.plan(dataset)), ordinal)

    /**
     * Filters strings contained in a literal list. Lists of one to eight non-null strings are
     * recognized by the columnar planner and compared as dictionary codes. Other list sizes and
     * lists containing null use the scalar predicate path.
     */
    def filterStringIn(values: String*)(using ev: A =:= String): Dataset[A] =
      dataset.filterStringLiterals(values.toVector)

    def filterStringLiterals(values: Vector[String])(using
        ev: A =:= String,
    ): Dataset[A] =
      val predicate = new DictionaryStringPredicate[A](values, ev)
      DatasetPlans(Plan.FilterOp(DatasetPlans.plan(dataset), predicate))

    /**
     * Transformation: Applies a function to each partition as an iterator-in/iterator-out
     * transformation. Returns a new Dataset representing the result. Does not trigger computation.
     */
    def mapPartitions[B](f: Iterator[A] => Iterator[B]): Dataset[B] =
      DatasetPlans(Plan.MapPartitionsOp(DatasetPlans.plan(dataset), f))

    /** Appends one window column per call. Partition keys, then order keys, then the frame. */
    def windowColumns(
        partitions: Vector[Int],
        keys: Vector[SortKey],
        calls: Vector[WindowCall],
    )(using ev: A =:= Row): Dataset[Row] =
      dataset.windowColumns(partitions, keys, calls, WindowFrame.default(keys))

    def windowColumns(
        partitions: Vector[Int],
        keys: Vector[SortKey],
        calls: Vector[WindowCall],
        frame: WindowFrame,
    )(using ev: A =:= Row): Dataset[Row] =
      DatasetPlans(
        TypedWindow.plan(
          DatasetErasure.widePlan(DatasetPlans.plan(dataset)),
          partitions,
          keys,
          calls,
          frame,
        ),
      )

    /**
     * Transformation: Rebalances data across exactly `numPartitions` partitions (shuffle-based).
     * Returns a new Dataset. Does not trigger computation.
     */
    def repartition(numPartitions: Int): Dataset[A] =
      DatasetPlans(Plan.RepartitionOp(DatasetPlans.plan(dataset), numPartitions))

    /**
     * Transformation: Coalesces data into `numPartitions` partitions. Currently implemented via a
     * shuffle for simplicity. Returns a new Dataset. Does not trigger computation.
     */
    def coalesce(numPartitions: Int): Dataset[A] =
      DatasetPlans(Plan.CoalesceOp(DatasetPlans.plan(dataset), numPartitions))

    /**
     * Transformation: Explicitly partitions a key-value dataset by key using the runtime's
     * configured partitioner into `numPartitions` partitions.
     */
    def partitionBy[K, V](numPartitions: Int)(using
        ev: A =:= (K, V),
    ): Dataset[(K, V)] =
      DatasetPlans(
        Plan.PartitionByOp(DatasetErasure.kvPlan(DatasetPlans.plan(dataset)), numPartitions),
      )

    // --- Key-Value Transformations ---

    /**
     * Transformation: Extracts the keys from the elements in the collection. Returns a new Dataset
     * representing the keys. Does not trigger computation.
     */
    def keys[K, V](using ev: A =:= (K, V)): Dataset[K] =
      DatasetPlans(TypedKeyValue.keys(DatasetErasure.kvPlan(DatasetPlans.plan(dataset))))

    /**
     * Transformation: Extracts the values from the elements in the collection. Returns a new
     * Dataset representing the values. Does not trigger computation.
     */
    def values[K, V](using ev: A =:= (K, V)): Dataset[V] =
      DatasetPlans(TypedKeyValue.values(DatasetErasure.kvPlan(DatasetPlans.plan(dataset))))

    /**
     * Transformation: Applies a function to the values of the elements in the collection. Returns
     * a new Dataset representing the result of the map. Does not trigger computation.
     */
    def mapValues[K, V, B](f: V => B)(using ev: A =:= (K, V)): Dataset[(K, B)] =
      DatasetPlans(TypedKeyValue.mapValues(DatasetErasure.kvPlan(DatasetPlans.plan(dataset)), f))

    /**
     * Maps the key of an `(Int, Int)` pair. A null key stays null and `f` is not called. The value
     * is unchanged. Generic [[map]] of an `(Int, Int)` pair is a
     * [[com.ewoodbury.scarlet.core.internal.Plan.MapOp]] and lowers when the function declares
     * `Tuple2 => Tuple2`. This drops a hash partitioner, because the key changed: `partitionBy`,
     * then this map, then `countByKey` shuffles on the new key.
     */
    def mapIntKey(f: Int => Int)(using ev: A =:= (Int, Int)): Dataset[(Int, Int)] =
      DatasetPlans(TypedKeyValue.mapIntKey(DatasetErasure.kvPlan(DatasetPlans.plan(dataset)), f))

    /**
     * Transformation: Filters the elements of the collection by the keys. Returns a new Dataset
     * representing the filtered result. Does not trigger computation.
     */
    def filterKeys[K, V](p: K => Boolean)(using ev: A =:= (K, V)): Dataset[(K, V)] =
      DatasetPlans(
        TypedKeyValue.filterSlot(
          DatasetErasure.kvPlan(DatasetPlans.plan(dataset)),
          ColumnPick.Key,
          p,
        ),
      )

    /**
     * Transformation: Filters the elements of the collection by the values. Returns a new Dataset
     * representing the filtered result. Does not trigger computation.
     */
    def filterValues[K, V](
        p: V => Boolean,
    )(using ev: A =:= (K, V)): Dataset[(K, V)] =
      DatasetPlans(
        TypedKeyValue.filterSlot(
          DatasetErasure.kvPlan(DatasetPlans.plan(dataset)),
          ColumnPick.Value,
          p,
        ),
      )

    /**
     * Filters an int join result by its key. This explicit form can filter the three join columns
     * without constructing a `(Int, (Int, Int))` tuple for each row. A general `filter` reads that
     * tuple. On an int inner join it is columnar and drops a null component without calling the
     * predicate. An outer join stays on the row path.
     */
    def filterJoinKey(p: Int => Boolean)(using
        ev: A =:= (Int, (Int, Int)),
    ): Dataset[A] =
      dataset.filterJoinColumn(p, IntJoinTriplePredicate.Slot.Key)

    /** Filters an int join result by the left value without constructing a row tuple. */
    def filterJoinLeft(p: Int => Boolean)(using
        ev: A =:= (Int, (Int, Int)),
    ): Dataset[A] =
      dataset.filterJoinColumn(p, IntJoinTriplePredicate.Slot.LeftValue)

    /** Filters an int join result by the right value without constructing a row tuple. */
    def filterJoinRight(p: Int => Boolean)(using
        ev: A =:= (Int, (Int, Int)),
    ): Dataset[A] =
      dataset.filterJoinColumn(p, IntJoinTriplePredicate.Slot.RightValue)

    def filterJoinColumn(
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
      DatasetPlans(Plan.FilterOp(DatasetPlans.plan(dataset), triplePredicate))

    /**
     * Transformation: Applies a function to the values of the elements in the collection. Returns
     * a new Dataset representing the result of the flatMap. Does not trigger computation.
     */
    def flatMapValues[K, V, B](f: V => IterableOnce[B])(using
        ev: A =:= (K, V),
    ): Dataset[(K, B)] =
      DatasetPlans(Plan.FlatMapValuesOp(DatasetErasure.kvPlan(DatasetPlans.plan(dataset)), f))

    // --- Wide Transformations (require shuffles) ---

    /**
     * Transformation: Groups values by key, requiring a shuffle operation. A null key is dropped
     * and does not form a group. Returns a new Dataset representing the grouped data. Does not
     * trigger computation.
     */
    def groupByKey[K, V](using ev: A =:= (K, V)): Dataset[(K, Iterable[V])] =
      DatasetPlans(TypedAggregate.group(DatasetErasure.kvPlan(DatasetPlans.plan(dataset))))

    /**
     * Transformation: Counts rows per key, requiring a shuffle. A null key is dropped and does not
     * form a row. A null value is counted; the operator does not read it. Returns one
     * `(key, count)` pair per distinct key. The count is an `Int` and wraps on overflow, the same
     * two's-complement wrap `HashReduce` uses. Does not trigger computation.
     */
    def countByKey[K, V](using ev: A =:= (K, V)): Dataset[(K, Int)] =
      DatasetPlans(TypedAggregate.count(DatasetErasure.kvPlan(DatasetPlans.plan(dataset))))

    /**
     * Counts and sums `(Int, Int)` values by key, requiring a shuffle. A null key is dropped. A
     * null value is counted and not added. The count is an `Int` and wraps. The sum is a `Long`.
     * One `(key, count, sum)` row per distinct key. Does not trigger computation.
     *
     * Generic `groupByKey.map` does not call this. The node is the witness, the way [[mapIntKey]]
     * is, and the planner does not inspect a grouped map.
     */
    def countSumByKey(using ev: A =:= (Int, Int)): Dataset[(Int, Int, Long)] =
      DatasetPlans(TypedAggregate.countSum(DatasetErasure.kvPlan(DatasetPlans.plan(dataset))))

    /**
     * Minimum `(Int, Int)` value by key, requiring a shuffle. A null key is dropped. A null value
     * is skipped. A key whose values are all null emits no row. One `(key, value)` row per
     * distinct key that has a present value. Does not trigger computation.
     *
     * Generic `groupByKey.map` does not call this. The node is the witness, the way
     * [[countSumByKey]] is, and the planner does not inspect a grouped map.
     */
    def minByKey(using ev: A =:= (Int, Int)): Dataset[(Int, Int)] =
      DatasetPlans(
        TypedAggregate.extremum(DatasetErasure.kvPlan(DatasetPlans.plan(dataset)), minimum = true),
      )

    /**
     * Maximum `(Int, Int)` value by key, requiring a shuffle. A null key is dropped. A null value
     * is skipped. A key whose values are all null emits no row. One `(key, value)` row per
     * distinct key that has a present value. Does not trigger computation.
     *
     * Generic `groupByKey.map` does not call this. The node is the witness, the way
     * [[countSumByKey]] is, and the planner does not inspect a grouped map.
     */
    def maxByKey(using ev: A =:= (Int, Int)): Dataset[(Int, Int)] =
      DatasetPlans(
        TypedAggregate.extremum(DatasetErasure.kvPlan(DatasetPlans.plan(dataset)), minimum = false),
      )

    /**
     * Counts and sums `(Long, Long)` values by key, requiring a shuffle. A null key is dropped. A
     * null value is counted and not added. The count is an `Int` and wraps. The sum is a `Long`.
     * One `(key, count, sum)` row per distinct key. Does not trigger computation.
     *
     * Generic `groupByKey.map` does not call this. The node is the witness, the way [[mapIntKey]]
     * is, and the planner does not inspect a grouped map.
     */
    def countSumByLongKey(using
        ev: A =:= (Long, Long),
    ): Dataset[(Long, Int, Long)] =
      DatasetPlans(TypedAggregate.countSum(DatasetErasure.kvPlan(DatasetPlans.plan(dataset))))

    /**
     * Counts and sums `(String, Int)` values by key, requiring a shuffle. A null key is dropped.
     * An empty string is a present key. A null value is counted and not added. The count is an
     * `Int` and wraps. The sum is a `Long`. One `(key, count, sum)` row per distinct key. Does not
     * trigger computation.
     *
     * Generic `groupByKey.map` does not call this. The node is the witness, the way [[mapIntKey]]
     * is, and the planner does not inspect a grouped map.
     */
    def countSumByStringKey(using
        ev: A =:= (String, Int),
    ): Dataset[(String, Int, Long)] =
      DatasetPlans(TypedAggregate.countSum(DatasetErasure.kvPlan(DatasetPlans.plan(dataset))))

    /**
     * Counts and sums `(Int, Long)` values by key, requiring a shuffle. A null key is dropped. A
     * null value is counted and not added. The count is an `Int` and wraps. The sum is a `Long`.
     * One `(key, count, sum)` row per distinct key. Does not trigger computation.
     *
     * Generic `groupByKey.map` does not call this. The node is the witness, the way [[mapIntKey]]
     * is, and the planner does not inspect a grouped map.
     */
    def countSumByIntLongKey(using
        ev: A =:= (Int, Long),
    ): Dataset[(Int, Int, Long)] =
      DatasetPlans(TypedAggregate.countSum(DatasetErasure.kvPlan(DatasetPlans.plan(dataset))))

    /**
     * Sorts by one int, long, string, date, timestamp, time, binary, or uuid column, then an
     * optional second of those kinds. Binary orders as unsigned bytes, shorter prefix first. Uuid
     * orders the most significant long as unsigned, then the least significant long as unsigned.
     */
    def sortColumn(ordinal: Int, descending: Boolean, second: Option[Int] = None)(using
        ev: A =:= Row,
    ): Dataset[Row] =
      val fields =
        WideFields.known(DatasetErasure.widePlan(DatasetPlans.plan(dataset))).getOrElse {
          throw new IllegalArgumentException("sort needs a wide schema")
        }
      dataset.acceptSort(fields, ordinal)
      second.foreach(next => dataset.acceptSort(fields, next))
      val keys = second match
        case Some(next) => Vector(SortKey(ordinal, descending), SortKey(next, false))
        case None => Vector(SortKey(ordinal, descending))
      DatasetPlans(
        WideRel.map(DatasetErasure.widePlan(DatasetPlans.plan(dataset)))(rel =>
          Rel.Sort(rel, keys),
        ),
      )

    def acceptSort(fields: Vector[ColumnField], ordinal: Int): Unit =
      val field = fields.lift(ordinal).getOrElse {
        throw new IllegalArgumentException(s"column $ordinal outside width ${fields.size}")
      }
      field.kind match
        case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Utf8 | ColumnKind.Date |
            ColumnKind.Timestamp | ColumnKind.Time | ColumnKind.Binary | ColumnKind.Uuid =>
          ()
        case other =>
          throw new IllegalArgumentException(s"sort column ${field.name} is $other")

    /**
     * Sorts `(Int, Int)` pairs ascending by column 0. Stores
     * [[com.ewoodbury.scarlet.core.internal.Rel.Sort]] of kind
     * [[com.ewoodbury.scarlet.core.internal.SortKind.IntKey]]. Generic [[sortBy]] stays an opaque
     * [[com.ewoodbury.scarlet.core.internal.Plan.SortByOp]] and runs on the row path. A scan of
     * int pairs lowers to a columnar rank split. An int-pair filter, including a stack of one,
     * sorts the survivor index and does not gather first. One int-pair project, one `mapIntKey`,
     * or one `filterKeys` or `filterValues` immediately above that map, on that scan or filter
     * stack lowers too. Neither function is read. A null input key stays null, is not passed to
     * `mapIntKey` or a key predicate, and orders as zero. A second slot, a whole-row filter above
     * that map, a second map, `mapValues`, and any other child stay on the row path. A null `Int`
     * key orders as zero and the row is retained. This matches `sortBy(_._1)` and is not a
     * null-safe ordering. A key or value filter drops a null in that column before the sort, while
     * the row path unboxes the null to `0`. Over the budget, with spill on, the survivor index is
     * spilled and dropped rows are not written. At or under the budget, and whenever spill is off,
     * the in-memory split runs and writes nothing.
     */
    def sortByIntKey(using ev: A =:= (Int, Int)): Dataset[(Int, Int)] =
      DatasetPlans(
        TypedSort.plan(DatasetErasure.kvPlan(DatasetPlans.plan(dataset)), SortKind.IntKey),
      )

    /**
     * Sorts `(Int, Int)` pairs by column 1 descending, then column 0 ascending. Stores
     * [[com.ewoodbury.scarlet.core.internal.Rel.Sort]] of kind
     * [[com.ewoodbury.scarlet.core.internal.SortKind.IntValueDesc]]. Generic [[sortBy]] stays an
     * opaque [[com.ewoodbury.scarlet.core.internal.Plan.SortByOp]] and runs on the row path. A
     * scan of int pairs, or a filter chain over one, lowers. One `mapIntKey`, and one `filterKeys`
     * or `filterValues` immediately above it, lower too. One int-pair project on that scan or
     * filter stack lowers. One int `mapValues` on that scan or filter stack lowers. Neither
     * function is read. A null value stays null and is not passed to `mapValues`. `take(n)` is a
     * bounded heap of `n` rows when `n` is below the live row count, and the full sort when `n`
     * covers every live row. Collect is that same full order. A second map, a slot above that
     * project or above `mapValues`, a second slot, a whole-row filter, an aggregate, or a join
     * under the sort stays on the row path. A null value or key orders as zero and stays null.
     * Ties keep input order.
     */
    def sortByIntValueDesc(using ev: A =:= (Int, Int)): Dataset[(Int, Int)] =
      DatasetPlans(
        TypedSort.plan(DatasetErasure.kvPlan(DatasetPlans.plan(dataset)), SortKind.IntValueDesc),
      )

    /**
     * Sorts `(Long, Long)` pairs ascending by column 0. Stores
     * [[com.ewoodbury.scarlet.core.internal.Rel.Sort]] of kind
     * [[com.ewoodbury.scarlet.core.internal.SortKind.LongKey]]. Generic [[sortBy]] stays an opaque
     * [[com.ewoodbury.scarlet.core.internal.Plan.SortByOp]] and runs on the row path. A scan of
     * long pairs, or key and value filters over that scan, lowers to a columnar rank split. Those
     * filters sort the survivor index. A long-pair row filter does the same, including a stack of
     * one. One long-pair project on that scan or filter stack lowers too. One key or value filter
     * immediately above that project lowers too. Neither function is read. `mapValues`, a second
     * map, a second slot, a whole-row filter above that project, and any other map, aggregate, or
     * join under the sort stay on the row path, as does a filter, join, aggregate, or projection
     * above the sort. A null `Long` key orders as zero and the row is retained. This matches
     * `sortBy(_._1)` and is not a null-safe ordering. Over the budget, with spill on, a survivor
     * index is spilled and dropped rows are not written. A dense input still writes one sorted run
     * per partition and merges `spillFanIn` at a time. One input partition is still sorted in
     * memory. At or under the budget, and whenever spill is off, the in-memory split runs and
     * writes nothing.
     */
    def sortByLongKey(using ev: A =:= (Long, Long)): Dataset[(Long, Long)] =
      DatasetPlans(
        TypedSort.plan(DatasetErasure.kvPlan(DatasetPlans.plan(dataset)), SortKind.LongKey),
      )

    /**
     * Sorts `(String, Int)` pairs ascending by column 0. Stores
     * [[com.ewoodbury.scarlet.core.internal.Rel.Sort]] of kind
     * [[com.ewoodbury.scarlet.core.internal.SortKind.StringKey]]. Generic [[sortBy]] stays an
     * opaque [[com.ewoodbury.scarlet.core.internal.Plan.SortByOp]] and runs on the row path. A
     * scan of string pairs, or key and value filters over that scan, lowers to a columnar rank
     * split. Those filters sort the survivor index. A whole-row string filter does the same,
     * including a stack of one. A map, aggregate, or join under the sort stays on the row path, as
     * does a filter, join, aggregate, or projection above it. A present key orders by
     * `String.compareTo` (UTF-16 code units). A null key orders as `""` and stays null. Ties keep
     * input order. This matches `sortBy(pair => if (pair._1 == null) "" else pair._1)`. Over the
     * budget, with spill on, a survivor index is spilled and dropped rows are not written. A dense
     * input still writes one sorted run per partition and merges `spillFanIn` at a time. One input
     * partition is still sorted in memory. At or under the budget, and whenever spill is off, the
     * in-memory split runs and writes nothing.
     */
    def sortByStringKey(using ev: A =:= (String, Int)): Dataset[(String, Int)] =
      DatasetPlans(
        TypedSort.plan(DatasetErasure.kvPlan(DatasetPlans.plan(dataset)), SortKind.StringKey),
      )

    /**
     * Sorts `(Long, Long)` pairs by column 1 descending, then column 0 ascending. Stores
     * [[com.ewoodbury.scarlet.core.internal.Rel.Sort]] of kind
     * [[com.ewoodbury.scarlet.core.internal.SortKind.LongValueDesc]]. Generic [[sortBy]] stays on
     * the row path. A scan, filters over that scan, one long-pair project, one key or value filter
     * above that project, or one `mapValues` on that scan or filter stack lowers. Neither function
     * is read. A second map, a slot above `mapValues`, a second slot, and a whole-row filter above
     * the project stay on the row path. A null orders as zero and stays null. Ties keep input
     * order.
     */
    def sortByLongValueDesc(using ev: A =:= (Long, Long)): Dataset[(Long, Long)] =
      DatasetPlans(
        TypedSort.plan(DatasetErasure.kvPlan(DatasetPlans.plan(dataset)), SortKind.LongValueDesc),
      )

    /**
     * Sorts `(String, Int)` pairs by the int value descending, then the string key ascending.
     * Stores [[com.ewoodbury.scarlet.core.internal.Rel.Sort]] of kind
     * [[com.ewoodbury.scarlet.core.internal.SortKind.StringValueDesc]]. Generic [[sortBy]] stays
     * on the row path. A scan, filters over that scan, one string-pair project, one key or value
     * filter above that project, or one `mapValues` on that scan or filter stack lowers. Neither
     * function is read. A second map, a slot above `mapValues`, a second slot, and a whole-row
     * filter above the project stay on the row path. A present key orders by `String.compareTo`. A
     * null key orders as `""` and stays null. A null value orders as zero and stays null. Ties
     * keep input order.
     */
    def sortByStringValueDesc(using
        ev: A =:= (String, Int),
    ): Dataset[(String, Int)] =
      DatasetPlans(
        TypedSort.plan(DatasetErasure.kvPlan(DatasetPlans.plan(dataset)), SortKind.StringValueDesc),
      )

    /**
     * Sorts `(Int, Long)` ascending by the int key. A null key orders as zero and stays null. A
     * null long stays null. The widening, or filters of it, lowers. A second map stays on the row
     * path. Generic [[sortBy]] stays on the row path.
     */
    def sortByIntLongKey(using ev: A =:= (Int, Long)): Dataset[(Int, Long)] =
      DatasetPlans(
        TypedSort.plan(DatasetErasure.kvPlan(DatasetPlans.plan(dataset)), SortKind.IntLongKey),
      )

    /**
     * Sorts `(Int, Long)` by the long value descending, then the int key ascending. A null long
     * orders as zero and stays null. One `Long => Long` map of the widening lowers. A filter above
     * that map stays on the row path. Generic [[sortBy]] stays on the row path.
     */
    def sortByIntLongValueDesc(using ev: A =:= (Int, Long)): Dataset[(Int, Long)] =
      DatasetPlans(
        TypedSort.plan(
          DatasetErasure.kvPlan(DatasetPlans.plan(dataset)),
          SortKind.IntLongValueDesc,
        ),
      )

    /**
     * Inner join on one int or long column. The right side is the build. A known build count at or
     * under the broadcast threshold broadcasts. Anything else hashes. A null key is dropped. A
     * null payload stays. Output is every left column, then every right column except the key.
     */
    def joinColumns(right: Dataset[Row], leftKey: Int, rightKey: Int)(using
        ev: A =:= Row,
    ): Dataset[Row] = dataset.wideJoin(right, leftKey, rightKey, None, outer = false)

    /** Inner hash join on one int or long column. The right side is the build. */
    def hashJoinColumns(right: Dataset[Row], leftKey: Int, rightKey: Int)(using
        ev: A =:= Row,
    ): Dataset[Row] =
      dataset.wideJoin(right, leftKey, rightKey, Some(false), outer = false)

    /**
     * Broadcasts `right` as the build and probes this collection. The matched rows are the same
     * multiset as [[hashJoinColumns]].
     */
    def broadcastJoinColumns(right: Dataset[Row], leftKey: Int, rightKey: Int)(using
        ev: A =:= Row,
    ): Dataset[Row] =
      dataset.wideJoin(right, leftKey, rightKey, Some(true), outer = false)

    /**
     * Left outer join on one int or long column. The right side is the build. A known build count
     * at or under the broadcast threshold broadcasts. Anything else hashes. A null key is dropped.
     * Each unmatched left row is kept once. A missing partner is invalid. A stored zero stays
     * present.
     */
    def leftJoinColumns(right: Dataset[Row], leftKey: Int, rightKey: Int)(using
        ev: A =:= Row,
    ): Dataset[Row] = dataset.wideJoin(right, leftKey, rightKey, None, outer = true)

    /** Left outer hash join on one int or long column. The right side is the build. */
    def hashLeftJoinColumns(right: Dataset[Row], leftKey: Int, rightKey: Int)(using
        ev: A =:= Row,
    ): Dataset[Row] =
      dataset.wideJoin(right, leftKey, rightKey, Some(false), outer = true)

    /**
     * Broadcasts `right` as the build and keeps unmatched rows of this collection. The rows are
     * the same multiset as [[hashLeftJoinColumns]].
     */
    def broadcastLeftJoinColumns(right: Dataset[Row], leftKey: Int, rightKey: Int)(using
        ev: A =:= Row,
    ): Dataset[Row] =
      dataset.wideJoin(right, leftKey, rightKey, Some(true), outer = true)

    def wideJoin(
        right: Dataset[Row],
        leftOrdinal: Int,
        rightOrdinal: Int,
        broadcast: Option[Boolean],
        outer: Boolean,
    )(using ev: A =:= Row): Dataset[Row] =
      val leftPlan = DatasetErasure.widePlan(DatasetPlans.plan(dataset))
      val left = JoinKey(leftOrdinal)
      val key = JoinKey(rightOrdinal)
      val joined = WideRel.join(leftPlan, DatasetPlans.plan(right)) { (leftRel, rightRel) =>
        Rel.Join(leftRel, rightRel, left, key, broadcast, outer)
      }
      DatasetPlans(joined)

    /**
     * Transformation: Joins this collection with another collection by key using shuffle-hash
     * join. A null key is dropped on both sides and does not match. Returns a new Dataset
     * representing the joined data. Does not trigger computation.
     */
    def shuffleHashJoin[K, V, W](other: Dataset[(K, W)])(using
        ev: A =:= (K, V),
    ): Dataset[(K, (V, W))] =
      DatasetPlans(
        TypedJoin.plan(
          DatasetErasure.kvPlan(DatasetPlans.plan(dataset)),
          DatasetPlans.plan(other),
          JoinPlace.Inner,
          Some(JoinHint.ShuffleHash),
        ),
      )

    /**
     * Transformation: Joins this collection with another collection by key using sort-merge join.
     * A null key is dropped on both sides before ordering and does not match. Returns a new
     * Dataset representing the joined data. Does not trigger computation.
     */
    def sortMergeJoin[K, V, W](other: Dataset[(K, W)])(using
        ev: A =:= (K, V),
    ): Dataset[(K, (V, W))] =
      DatasetPlans(
        TypedJoin.plan(
          DatasetErasure.kvPlan(DatasetPlans.plan(dataset)),
          DatasetPlans.plan(other),
          JoinPlace.Inner,
          Some(JoinHint.SortMerge),
        ),
      )

    /**
     * Transformation: Joins this collection with another collection by key using broadcast-hash
     * join. The result matches a shuffle-hash join in multiplicity, values, and null semantics.
     * Order is unspecified. Returns a new Dataset representing the joined data. Does not trigger
     * computation.
     */
    def broadcastJoin[K, V, W](other: Dataset[(K, W)])(using
        ev: A =:= (K, V),
    ): Dataset[(K, (V, W))] =
      DatasetPlans(
        TypedJoin.plan(
          DatasetErasure.kvPlan(DatasetPlans.plan(dataset)),
          DatasetPlans.plan(other),
          JoinPlace.Inner,
          Some(JoinHint.Broadcast),
        ),
      )

    /**
     * Sums the left value of an int inner join once per match, grouped by the join key.
     *
     * The plan stores the sum as a [[com.ewoodbury.scarlet.core.internal.Rel.Aggregate]] over the
     * wide [[com.ewoodbury.scarlet.core.internal.Rel.Join]] of the two pair scans, so the column
     * path lowers it onto the wide join and grouped sums SQL runs, and the per-side aggregates run
     * on the int-key group kernel. An explicit broadcast hint keeps the broadcast join; every
     * other hint joins by shuffle hash. A null key was already dropped by the join and never
     * matches. A null left value that matches adds as zero, and a group whose matched values were
     * all null publishes the zero a hand-written `toLong` unboxes to. A plan that is not an int
     * inner join, and any kernel that declines, stays on the row path.
     */
    def sumJoinLeft(using ev: A =:= (Int, (Int, Int))): Dataset[(Int, Long)] =
      dataset.sumJoinColumn(JoinSumColumn.Left)

    /** Sums the right value of an int inner join once per match, grouped by the join key. */
    def sumJoinRight(using ev: A =:= (Int, (Int, Int))): Dataset[(Int, Long)] =
      dataset.sumJoinColumn(JoinSumColumn.Right)

    def sumJoinColumn(column: JoinSumColumn)(using
        ev: A =:= (Int, (Int, Int)),
    ): Dataset[(Int, Long)] =
      DatasetPlans.plan(dataset) match
        case Plan.RelOp(Rel.Join(_, _, _, _, _, false, JoinPlace.Inner, hint), sources, _)
            if sources.size == 2 =>
          val pair =
            Schema(
              Vector(
                ColumnField("k", ColumnKind.Int32),
                ColumnField("v", ColumnKind.Int32),
              ),
            )
          DatasetPlans(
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
          DatasetPlans(
            TypedAggregate.reduce(
              Plan.MapOp(DatasetPlans.plan(dataset), new JoinSumProjection[A](column, ev)),
              LongSum,
            ),
          )

    /**
     * Action: Sums `(Int, Int)` values by key as a `Long` and folds those group sums into one
     * `Long`. Empty input returns zero. A null component drops the row before a preceding filter
     * or pair map. Any other cell type fails. The total does not wrap at `Int`. A source of int
     * pairs runs the wide kernel and does not build a `Seq`. A preceding `filter`, `filterKeys`,
     * `filterValues`, or pair `map` runs inside that scan and does not build the filtered or
     * projected pairs. Primitive source descriptors provide the type for empty sources. Any other
     * shape sums through the row engine. `reduceByKey` still applies its `(Int, Int) => Int`
     * operator.
     */
    def groupedSum(using ev: A =:= (Int, Int)): Long =
      retained(dataset)(
        DatasetService.get.groupedSum(DatasetErasure.kvPlan(DatasetPlans.plan(dataset))),
      )
