package com.ewoodbury.scarlet.execution

/**
 * Kernel of [[PhysicalOp.Agg]].
 *
 * The shape string is this case name and the child. [[IntExtremum]] also prints `min` or `max`. A
 * wide SQL group is [[PhysicalOp.WideGroup]], not a case here.
 */
enum AggForm:

  /**
   * Int hash reduce. `tag` is the binder tag the builder stored. The child schema does not set it.
   */
  case HashAggregate(tag: PhysicalOp.HashAggregateTag)

  /**
   * In-memory hash reduce of `(Long, Long)` pairs. The child is an [[PhysicalOp.Exchange]]. The
   * kernel partial-reduces, partitions with `Long.hashCode`, and reduces each bucket. There is no
   * spill path. Output kind is [[PhysicalOp.Kind.LongPairs]].
   */
  case LongHashAggregate

  /**
   * In-memory hash reduce of `(String, Int)` pairs. The child is an [[PhysicalOp.Exchange]]. The
   * kernel partial-reduces by dictionary code, partitions with `StringHash`, and reduces each
   * bucket. A null key is dropped. `""` is kept. A null value stays on the row path. There is no
   * spill path. Output kind is [[PhysicalOp.Kind.StringPairs]].
   */
  case StringHashAggregate

  /**
   * `groupByKey`. The child is an [[PhysicalOp.Exchange]]. The kernel shuffles. A null key is
   * dropped. One grouped batch is published per shuffle partition, including an empty bucket.
   * Output kind is [[PhysicalOp.Kind.GroupedInts]] for a [[PhysicalOp.Kind.Pairs]] child,
   * [[PhysicalOp.Kind.GroupedStrings]] for a [[PhysicalOp.Kind.StringPairs]] child, and
   * [[PhysicalOp.Kind.GroupedLongs]] for a [[PhysicalOp.Kind.LongPairs]] child. A clear value bit
   * on those three stays in the group. Spill refuses it before a file is opened. An int-to-long
   * [[PhysicalOp.IntLongMapValue]] child publishes [[PhysicalOp.Kind.GroupedIntLongs]]: the key
   * stays `Int32`, the values stay `Int64`, and a null value stays in the list. That group does
   * not spill. Any other child is a planner bug. There is no partial combine and no sort. Spill
   * off keeps the in-memory groups and writes nothing. Spill on slices one over-budget
   * post-exchange bucket in input order. A morsel whose group table does not fit throws
   * [[com.ewoodbury.scarlet.columnar.ClosedKernelRefusal]] before that table. The appended groups
   * are not bounded by the budget.
   */
  case GroupByKey

  /**
   * One map directly above [[GroupByKey]]. The child is that group. The user function stays on the
   * logical plan. Execution decodes the child once through
   * [[com.ewoodbury.scarlet.execution.ColumnarInterpreter.decodeFor]] and runs the function on
   * each `(K, Iterable[V])`. The function is not a columnar map and is not inspected. Output kind
   * stays the grouped kind of the child. `values` and `take` do not use this node. Int, long, and
   * string `keys` stay a distinct-key scan.
   */
  case GroupedDecode

  /**
   * `countByKey`. The child is an [[PhysicalOp.Exchange]], or an int inner hash join of two
   * exchanges. The exchange child is shuffled by the kernel. The hash-join child is not wrapped in
   * another exchange and has no inserted project: the join key is unchanged, and the count is the
   * per-key product of the two sides. A null key is dropped. The value column is not read, so a
   * null value still counts. One `(key, count)` row is published per distinct key, including an
   * empty bucket. Output kind is [[PhysicalOp.Kind.Pairs]] for a [[PhysicalOp.Kind.Pairs]] child,
   * for that hash join, and for a triple [[PhysicalOp.Project]] whose schema is `[Int32, Int64]`.
   * That project keeps kind [[PhysicalOp.Kind.Triples]]; the count still publishes int pairs and
   * reads only the projected key. A [[PhysicalOp.Kind.LongPairs]] child publishes
   * [[PhysicalOp.Kind.LongCounts]], and a [[PhysicalOp.Kind.StringPairs]] child publishes
   * [[PhysicalOp.Kind.StringPairs]]. Any other child is a planner bug. The count is an `Int` and
   * wraps. A long count is `[Int64, Int32]`. The long estimate charges 8-byte keys. The string
   * estimate charges dictionary bytes. With spill off, an input that does not fit the budget
   * throws [[com.ewoodbury.scarlet.columnar.ClosedKernelRefusal]] before the table is allocated,
   * and the action fails instead of rerunning on rows. With spill on, an over-budget post-exchange
   * bucket spills. A count table that still does not fit throws
   * [[com.ewoodbury.scarlet.columnar.ClosedKernelRefusal]]. The running partial is `O(distinct
   * keys)`.
   */
  case CountByKey

  /**
   * Count and sum of `(Int, Int)` pairs. The child is an [[PhysicalOp.Exchange]]. The kernel
   * shuffles. A null key is dropped. A null value is counted and not added. One `(key, count,
   * sum)` row per distinct key, including an empty bucket. Output kind is
   * [[PhysicalOp.Kind.CountSums]]. The schema is `[Int32, Int64, Int64]`. The count narrows to
   * `Int` at decode and wraps. The table grows from a small capacity with the distinct keys.
   */
  case CountSum

  /**
   * Count and sum of `(Long, Long)` pairs. The child is an [[PhysicalOp.Exchange]]. The kernel
   * shuffles with the long-key exchange. A null key is dropped. A null value is counted and not
   * added. One `(key, count, sum)` row per distinct key, including an empty bucket. Output kind is
   * [[PhysicalOp.Kind.LongCountSums]]. The schema is `[Int64, Int64, Int64]`. The count narrows to
   * `Int` at decode and wraps. There is no spill path.
   */
  case LongCountSum

  /**
   * Count and sum of `(String, Int)` pairs. The child is an [[PhysicalOp.Exchange]]. The kernel
   * shuffles with the string-key exchange. A null key is dropped. An empty string is a present
   * key. A null value is counted and not added. One `(key, count, sum)` row per distinct key,
   * including an empty bucket. Output kind is [[PhysicalOp.Kind.StringCountSums]]. The schema is
   * `[Utf8Dict, Int64, Int64]`. The count narrows to `Int` at decode and wraps. There is no spill
   * path.
   */
  case StringCountSum

  /**
   * Non-adding `reduceByKey` of an int key and a long value. The child is an
   * [[PhysicalOp.Exchange]]. The kernel shuffles on the int key. Addition stays [[HashAggregate]]
   * with [[PhysicalOp.HashAggregateTag.IntLongSum]]. A null key is dropped. A null value stays
   * null until another value arrives. Output kind is [[PhysicalOp.Kind.Pairs]]. The schema is
   * `[Int32, Int64]`. There is no spill path.
   */
  case IntLongHashAggregate

  /**
   * Count and sum of `(Int, Long)` pairs. The child is an [[PhysicalOp.Exchange]]. The kernel
   * shuffles on the int key. A null key is dropped. A null value is counted and not added. Output
   * kind is [[PhysicalOp.Kind.CountSums]]. The schema is `[Int32, Int64, Int64]`. There is no
   * spill path.
   */
  case IntLongCountSum

  /**
   * Min or max of `(Int, Int)` pairs. The child is an [[PhysicalOp.Exchange]]. The kernel
   * shuffles. A null key is dropped. A null value is skipped, and a key whose values are all null
   * emits no row. `minimum` selects the min. Output kind is [[PhysicalOp.Kind.Pairs]]. The schema
   * is `[Int32, Int32]`.
   */
  case IntExtremum(minimum: Boolean)
