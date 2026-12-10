package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.LogicalType
import com.ewoodbury.scarlet.core.{TypedJoin => _, *}
import com.ewoodbury.scarlet.execution.schema.KernelChoice

/**
 * One columnar operator, lowered from a logical [[com.ewoodbury.scarlet.core.Plan]].
 *
 * User functions stay on the logical plan, so lowering and interpretation have to agree node for
 * node. A straight int, long, float, or string filter/project chain can be one
 * [[PhysicalOp.Pipeline]] node. A boolean filter chain is one [[PhysicalOp.Filter]] per step.
 * Other filters and projects remain one node per step. [[PhysicalOp.Project]] and `Pipeline` keep
 * the child kind. [[PhysicalOp.Column]] narrows an int or long pair to one column and shares its
 * arrays. [[PhysicalOp.MapValue]] rewrites an int or long value and keeps the pair.
 * [[PhysicalOp.GroupedDecode]] is one map directly above [[PhysicalOp.GroupByKey]]. The function
 * stays on the logical plan. Execution decodes the grouped batch once and applies it to each
 * `(K, Iterable[V])`. [[PhysicalOp.Exchange]] sits under the hash aggregates,
 * [[PhysicalOp.GroupByKey]], [[PhysicalOp.CountByKey]], and [[PhysicalOp.CountSum]], and on each
 * side of a shuffled [[PhysicalOp.TypedJoin]]. Those kernels perform the shuffle. Interpreting the
 * boundary on its own does not. A broadcast [[PhysicalOp.TypedJoin]] has no exchange.
 * [[PhysicalOp.BuildSide]] chooses which child of an inner broadcast join is built. The planner
 * records the right child. Hash and broadcast do not spill. Sort-merge runs in memory and throws
 * instead of spilling.
 */
enum PhysicalOp:
  case Scan(sourceKind: PhysicalOp.Kind, partitions: Seq[Partition[_]])
  case Filter(child: PhysicalOp, slot: PhysicalOp.Slot)
  case Project(child: PhysicalOp)

  /**
   * One column of an int, long, or string pair, or the key of a `countByKey` witness. Kind is
   * [[PhysicalOp.Kind.Ints]], [[PhysicalOp.Kind.Longs]] for a long pair or the key of a long
   * count, or [[PhysicalOp.Kind.Strings]] for a string key.
   */
  case Column(child: PhysicalOp, columnOrdinal: Int)

  /**
   * `mapValues` whose new value is an unboxed int or long. Kind stays the pair kind, including
   * [[PhysicalOp.Kind.StringPairs]].
   */
  case MapValue(child: PhysicalOp)

  /**
   * `mapValues` whose int value becomes a long. Kind stays the child's kind. The schema is
   * `[Int32, Int64]`. That layout is not the triple-project assumption.
   */
  case IntLongMapValue(child: PhysicalOp)

  /**
   * `mapIntKey` rewrites column 0. Kind stays [[PhysicalOp.Kind.Pairs]]. A null key stays null and
   * the function is not called. The plan node is the witness. The function is not inspected.
   */
  case MapKey(child: PhysicalOp)

  /**
   * An element pipeline of `steps`, the outer consecutive logical FilterOp/MapOp nodes, innermost
   * first. The node carries their functions, so interpretation does not read them from Plan.
   */
  case Pipeline(child: PhysicalOp, steps: List[ColumnarPlanner.ElementStep])

  /** Concatenation of two same-kind inputs. Ordering is unknown; both sides are encoded. */
  case Union(left: PhysicalOp, right: PhysicalOp)

  /**
   * Whole-row distinct of a wide column tree. One row per distinct tuple, first-seen order. Nulls
   * in a column compare equal.
   */
  case WideDistinct(child: PhysicalOp)

  /**
   * Left rows of a wide column tree that also appear on the right. Distinct keeps the first left
   * copy. `all` keeps one copy per matching pair. Nulls in a column compare equal. Output is one
   * partition.
   */
  case WideIntersect(left: PhysicalOp, right: PhysicalOp, all: Boolean = false)

  /**
   * Left rows of a wide column tree that do not appear on the right. Distinct keeps the first left
   * copy. `all` subtracts multiplicities. Nulls in a column compare equal. Output is one
   * partition.
   */
  case WideExcept(left: PhysicalOp, right: PhysicalOp, all: Boolean = false)

  /** Ranking or aggregate window. Output is one partition with one column per call. */
  case WideWindow(
      child: PhysicalOp,
      partitions: Vector[Int],
      keys: Vector[SortKey],
      calls: Vector[WindowCall],
      frame: WindowFrame,
  )

  /** Whole-row dedupe of an [[Exchange]] child. One row per distinct value, order unspecified. */
  case Dedupe(child: PhysicalOp)
  case Exchange(child: PhysicalOp)

  /**
   * Int hash reduce. `tag` is the binder tag the builder stored. The child schema does not set it.
   */
  case HashAggregate(child: PhysicalOp, tag: PhysicalOp.HashAggregateTag)

  /**
   * In-memory hash reduce of `(Long, Long)` pairs. `child` is an [[Exchange]]. The kernel
   * partial-reduces, partitions with `Long.hashCode`, and reduces each bucket. There is no spill
   * path. Output kind is [[PhysicalOp.Kind.LongPairs]].
   */
  case LongHashAggregate(child: PhysicalOp)

  /**
   * In-memory hash reduce of `(String, Int)` pairs. `child` is an [[Exchange]]. The kernel
   * partial-reduces by dictionary code, partitions with `StringHash`, and reduces each bucket. A
   * null key is dropped. `""` is kept. A null value stays on the row path. There is no spill path.
   * Output kind is [[PhysicalOp.Kind.StringPairs]].
   */
  case StringHashAggregate(child: PhysicalOp)

  /**
   * One typed join. [[com.ewoodbury.scarlet.execution.schema.KernelChoice]] names the kernel: key
   * family, place, and hash, broadcast, or sort-merge. The shape printer uses that name.
   *
   * Hash and sort-merge store an [[Exchange]] on each side. The kernel shuffles. Broadcast stores
   * the children unexchanged. An inner broadcast records [[BuildSide]]. The planner records
   * [[BuildSide.Right]]. A later cost-based pass may choose the left child. A hash or broadcast
   * right outer builds the left input and probes the right. A left outer builds the right input.
   * Sort-merge outer has no build table. A null key is dropped on an inner join. An outer join
   * keeps a null key on the preserved side and marks the missing partner absent. A null value on
   * an int join is a clear validity bit. A null value on a long or string outer join stays on the
   * row path. Wide joins and [[JoinProbeSum]] are not this node.
   */
  case TypedJoin(
      left: PhysicalOp,
      right: PhysicalOp,
      choice: KernelChoice,
      buildSide: Option[PhysicalOp.BuildSide],
  )

  /**
   * Sum of one int join column, grouped by the join key, updated from the probe.
   *
   * Shuffle-hash and sort-merge wrap `left` and `right` in exchanges. The kernel builds the left
   * bucket and probes the right. Sort-merge is that hash probe: it does not sort. An explicit
   * broadcast hint leaves both children unexchanged. The left child is still the build, so
   * [[ProbeMeasure.Left]] is the left column. A null key is not a probe hit. Each match adds the
   * measured column as a `Long`. The group key is that match's key column, not the hash slot. The
   * match columns are not written. [[ProbeMeasure]] records which side. Output kind is
   * [[PhysicalOp.Kind.IntLongSums]], schema `(Int32, Int64)`. A null measured value adds as zero.
   * A shuffled build bucket over the spill budget declines and does not write the matches. A
   * broadcast build whose retained estimate is above `broadcastBuildBudgetBytes` declines before
   * the table is allocated and does not write the matches. Outer joins do not use this node.
   */
  case JoinProbeSum(left: PhysicalOp, right: PhysicalOp, measure: PhysicalOp.ProbeMeasure)

  /**
   * `groupByKey`. The child is an [[PhysicalOp.Exchange]]. The kernel shuffles. A null key is
   * dropped. One grouped batch is published per shuffle partition, including an empty bucket.
   * Output kind is [[PhysicalOp.Kind.GroupedInts]] for a [[PhysicalOp.Kind.Pairs]] child,
   * [[PhysicalOp.Kind.GroupedStrings]] for a [[PhysicalOp.Kind.StringPairs]] child, and
   * [[PhysicalOp.Kind.GroupedLongs]] for a [[PhysicalOp.Kind.LongPairs]] child. A clear value bit
   * on those three stays in the group. Spill refuses it before a file is opened. An int-to-long
   * [[IntLongMapValue]] child publishes [[PhysicalOp.Kind.GroupedIntLongs]]: the key stays
   * `Int32`, the values stay `Int64`, and a null value stays in the list. That group does not
   * spill. Any other child is a planner bug. There is no partial combine and no sort. Spill off
   * keeps the in-memory groups and writes nothing. Spill on slices one over-budget post-exchange
   * bucket in input order. A morsel whose group table does not fit throws
   * [[com.ewoodbury.scarlet.columnar.ClosedKernelRefusal]] before that table. The appended groups
   * are not bounded by the budget.
   */
  case GroupByKey(child: PhysicalOp)

  /**
   * One map directly above [[GroupByKey]]. `child` is that group. The user function stays on the
   * logical plan. Execution decodes `child` once through
   * [[com.ewoodbury.scarlet.execution.ColumnarInterpreter.decodeFor]] and runs the function on
   * each `(K, Iterable[V])`. The function is not a columnar map and is not inspected. Output kind
   * stays the grouped kind of `child`. `values` and `take` do not use this node. Int, long, and
   * string `keys` stay a distinct-key scan.
   */
  case GroupedDecode(child: PhysicalOp)

  /**
   * `countByKey`. The child is an [[PhysicalOp.Exchange]], or an int inner [[HashJoin]] of two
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
  case CountByKey(child: PhysicalOp)

  /**
   * Count and sum of `(Int, Int)` pairs. The child is an [[Exchange]]. The kernel shuffles. A null
   * key is dropped. A null value is counted and not added. One `(key, count, sum)` row per
   * distinct key, including an empty bucket. Output kind is [[PhysicalOp.Kind.CountSums]]. The
   * schema is `[Int32, Int64, Int64]`. The count narrows to `Int` at decode and wraps. The table
   * grows from a small capacity with the distinct keys.
   */
  case CountSum(child: PhysicalOp)

  /**
   * Count and sum of `(Long, Long)` pairs. The child is an [[Exchange]]. The kernel shuffles with
   * the long-key exchange. A null key is dropped. A null value is counted and not added. One
   * `(key, count, sum)` row per distinct key, including an empty bucket. Output kind is
   * [[PhysicalOp.Kind.LongCountSums]]. The schema is `[Int64, Int64, Int64]`. The count narrows to
   * `Int` at decode and wraps. There is no spill path.
   */
  case LongCountSum(child: PhysicalOp)

  /**
   * Count and sum of `(String, Int)` pairs. The child is an [[Exchange]]. The kernel shuffles with
   * the string-key exchange. A null key is dropped. An empty string is a present key. A null value
   * is counted and not added. One `(key, count, sum)` row per distinct key, including an empty
   * bucket. Output kind is [[PhysicalOp.Kind.StringCountSums]]. The schema is
   * `[Utf8Dict, Int64, Int64]`. The count narrows to `Int` at decode and wraps. There is no spill
   * path.
   */
  case StringCountSum(child: PhysicalOp)

  /**
   * Global sort of an int-pair scan. Each source partition is sorted by effective key, then the
   * sorted runs are rank-merged into `defaultShufflePartitions`. A null key orders as zero and
   * stays null. A null value stays null. Ties keep input order. Output kind is
   * [[PhysicalOp.Kind.Pairs]].
   *
   * The ordering tag is [[OrderingTag.Sorted]] with `Seq(0)` and `Seq(true)`. That is ascending by
   * effective key: a null key orders as zero and stays null in the output. The tag is not a claim
   * that column 0 is non-null.
   */
  case SortByIntKey(child: PhysicalOp)

  /**
   * Global sort of an int-pair scan, of one int-pair project on that scan or filter stack, of one
   * key map on that scan or filter stack, of one key or value filter immediately above that map,
   * or of one int `mapValues` on that scan or filter stack, by effective value descending, then
   * effective key ascending. Neither function is read. The sort orders the published pairs. A null
   * input key stays null, is not passed to the key function, and orders as zero. A null value
   * stays null, is not passed to `mapValues`, and orders as zero. Ties keep input order. `take(n)`
   * is a bounded heap of `n` rows when `n` is below the live row count. When `n` covers every live
   * row, take is the full sort rather than that heap. Collect is the same full order. Output kind
   * is [[PhysicalOp.Kind.Pairs]].
   *
   * The ordering tag is [[OrderingTag.Sorted]] with `Seq(1, 0)` and `Seq(false, true)`.
   */
  case SortByIntValueDesc(child: PhysicalOp)

  /**
   * Global sort of a long-pair scan. Each source partition is sorted by effective key, then the
   * sorted runs are rank-merged into `defaultShufflePartitions`. A null key orders as zero and
   * stays null. A null value stays null. Ties keep input order. Output kind is
   * [[PhysicalOp.Kind.LongPairs]].
   *
   * The ordering tag is [[OrderingTag.Sorted]] with `Seq(0)` and `Seq(true)`. That is ascending by
   * effective key: a null key orders as zero and stays null in the output. The tag is not a claim
   * that column 0 is non-null. Over the budget, with spill on, each input partition is one sorted
   * run and the runs are merged. One input partition is still sorted in memory. At or under the
   * budget, and whenever spill is off, the in-memory split runs and writes nothing.
   */
  case SortByLongKey(child: PhysicalOp)

  /**
   * Global sort of a string-pair scan. Each source partition is sorted by effective key, then the
   * sorted runs are rank-merged into `defaultShufflePartitions`. A present key orders by
   * `String.compareTo` (UTF-16 code units). A null key orders as `""` and stays null. Ties keep
   * input order. Output kind is [[PhysicalOp.Kind.StringPairs]]. Over the budget, with spill on,
   * each input partition is one sorted run and the runs are merged. One input partition is still
   * sorted in memory. At or under the budget, and whenever spill is off, the in-memory split runs
   * and writes nothing.
   *
   * The ordering tag is [[OrderingTag.Sorted]] with `Seq(0)` and `Seq(true)`. That is ascending by
   * effective key: a null key orders as `""` and stays null in the output. The tag is not a claim
   * that column 0 is non-null.
   */
  case SortByStringKey(child: PhysicalOp)

  /**
   * Global sort of published long pairs by effective value descending, then effective key
   * ascending. A null orders as zero and stays null. Ties keep input order. Output kind is
   * [[PhysicalOp.Kind.LongPairs]]. There is no spill. `take` decodes a prefix of this order.
   *
   * The ordering tag is [[OrderingTag.Sorted]] with `Seq(1, 0)` and `Seq(false, true)`.
   */
  case SortByLongValueDesc(child: PhysicalOp)

  /**
   * Global sort of published string pairs by the int value descending, then the string key
   * ascending. A null key orders as `""` and stays null. A null value orders as zero and stays
   * null. Ties keep input order. Output kind is [[PhysicalOp.Kind.StringPairs]]. There is no
   * spill. `take` decodes a prefix of this order.
   *
   * The ordering tag is [[OrderingTag.Sorted]] with `Seq(1, 0)` and `Seq(false, true)`.
   */
  case SortByStringValueDesc(child: PhysicalOp)

  /**
   * Direct physical children. A scan has none. Every operator stores its children as constructor
   * arguments, so a new case cannot hide a key map from [[MapIntKey.inTree]].
   */
  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Product",
    ),
  )
  def children: List[PhysicalOp] =
    this.productIterator.collect { case child: PhysicalOp => child }.toList

  def kind: PhysicalOp.Kind = PhysicalOpKind.of(this)

  /**
   * Output columns. [[kind]] stays the admission enum. A [[Project]] whose child kind is
   * [[PhysicalOp.Kind.Triples]] reports `[Int32, Int64]`.
   */
  def schema: IndexedSeq[LogicalType] = PhysicalSchema.of(this)

  /**
   * An int inner join, or a filter or project stacked on one. An outer join is a triple batch with
   * an absent side, so a whole-row filter or a map on it stays on the row path.
   */
  def isInnerTriple: Boolean = this match
    case TypedJoin(_, _, choice, _) if JoinNode.intInner(choice) => true
    case Filter(child, _) => child.isInnerTriple
    case Project(child) => child.isInnerTriple
    case _ => false

  /**
   * A null value can ride along. A whole-row filter or a map above an inner join still wants that
   * bit. A slot filter does not: its kernel rejects a null component.
   */
  def keepsTripleAbsence: Boolean = this match
    case TypedJoin(_, _, choice, _) if JoinNode.intInner(choice) => true
    case Filter(child, PhysicalOp.Slot.TripleRow) => child.keepsTripleAbsence
    case Project(child) => child.keepsTripleAbsence
    case _ => false

  /**
   * Root of a whole-row filter or a map. [[ColumnarInterpreter.interpret]] asks the join to keep
   * null values only for this root. A bare join stays on the unboxing encode.
   */
  def requestsTripleAbsence: Boolean = this match
    case Project(child) => child.keepsTripleAbsence
    case Filter(child, PhysicalOp.Slot.TripleRow) => child.keepsTripleAbsence
    case _ => false

  /** Operator nesting, without data. */
  def shape: String = PhysicalOpShape.of(this)

  /**
   * Non-adding `reduceByKey` of an int key and a long value. The child is an [[Exchange]]. The
   * kernel shuffles on the int key. Addition stays [[HashAggregate]] with
   * [[PhysicalOp.HashAggregateTag.IntLongSum]]. A null key is dropped. A null value stays null
   * until another value arrives. Output kind is [[PhysicalOp.Kind.Pairs]]. The schema is
   * `[Int32, Int64]`. There is no spill path.
   */
  case IntLongHashAggregate(child: PhysicalOp)

  /**
   * Count and sum of `(Int, Long)` pairs. The child is an [[Exchange]]. The kernel shuffles on the
   * int key. A null key is dropped. A null value is counted and not added. Output kind is
   * [[PhysicalOp.Kind.CountSums]]. The schema is `[Int32, Int64, Int64]`. There is no spill path.
   */
  case IntLongCountSum(child: PhysicalOp)

  /**
   * Global sort of `(Int, Long)` by the int key ascending. A null key orders as zero and stays
   * null. A null long stays null. One filter of the widening lowers. A second map stays on the row
   * path. Output kind is [[PhysicalOp.Kind.Pairs]]. The schema is `[Int32, Int64]`. There is no
   * spill. The ordering tag is ascending on column 0.
   */
  case SortByIntLongKey(child: PhysicalOp)

  /**
   * Global sort of `(Int, Long)` by the long value descending, then the int key ascending. A null
   * long orders as zero and stays null. A null key orders as zero and stays null. Ties keep input
   * order. Output kind is [[PhysicalOp.Kind.Pairs]]. The schema is `[Int32, Int64]`. There is no
   * spill. `take` is not a separate heap.
   */
  case SortByIntLongValueDesc(child: PhysicalOp)

  /**
   * Min or max of `(Int, Int)` pairs. The child is an [[Exchange]]. The kernel shuffles. A null
   * key is dropped. A null value is skipped, and a key whose values are all null emits no row.
   * `minimum` selects the min. Output kind is [[PhysicalOp.Kind.Pairs]]. The schema is
   * `[Int32, Int32]`.
   */
  case IntExtremum(child: PhysicalOp, minimum: Boolean)

  /**
   * Filter one column of a wide row. The child is a wide scan, filter, or project. A null in the
   * predicate column is dropped. A null in another column stays. Output kind is the child's kind.
   * There is no spill.
   */
  case WideFilter(child: PhysicalOp, columnOrdinal: Int, compare: ColumnCompare)

  /**
   * Each output column is a child column or an expression tree over child columns. A null input
   * yields null. Output kind is the child's kind. There is no spill. The narrow `steps` and the
   * output `fields` are worked out once, when the project is lowered.
   */
  case WideProject(
      child: PhysicalOp,
      steps: Vector[com.ewoodbury.scarlet.columnar.NarrowPipeline.Step],
      fields: Vector[ColumnField],
  )

  /**
   * Inner hash join of two wide rows on one int or long key. The right side is the build. A null
   * key is dropped. A null payload stays. Output kind is [[PhysicalOp.Kind.Columns]]. There is no
   * spill.
   */
  case WideHashJoin(left: PhysicalOp, right: PhysicalOp, leftKey: Int, rightKey: Int)

  /**
   * Inner broadcast join of two wide rows. The right side is the build and is joined with every
   * left batch. Nulls follow [[WideHashJoin]]. Output kind is [[PhysicalOp.Kind.Columns]]. There
   * is no spill.
   */
  case WideBroadcastJoin(left: PhysicalOp, right: PhysicalOp, leftKey: Int, rightKey: Int)

  /**
   * Group one int or long column, or two, and aggregate one numeric column: count, sum, min, and
   * max. A null in either key is dropped. A null measure is counted and skipped by sum, min, and
   * max. A key whose measures are all null still emits a row. `key2` empty is the one-key group.
   * `distinct` appends one long column. `textMin` appends the min of one other string column.
   * Output kind is [[PhysicalOp.Kind.Columns]]. There is no spill. This does not call
   * `groupByKey`. A keyed group emits one partition per shuffle bucket; order is first-seen only
   * inside a partition.
   */
  case WideGroup(
      child: PhysicalOp,
      key: Int,
      measure: Int,
      key2: Option[Int],
      distinct: Option[Int] = None,
      textMin: Option[Int] = None,
  )

  /**
   * Group whose key list or measure list is not one of the existing kernels. Output kind is
   * [[PhysicalOp.Kind.Columns]]. There is no spill. A keyed group emits one partition per shuffle
   * bucket; order is first-seen only inside a partition.
   */
  case WideGroupList(
      child: PhysicalOp,
      keys: Vector[Int],
      measures: Vector[com.ewoodbury.scarlet.core.Measure],
  )

  /**
   * Global sort of one or more int, long, double, decimal, or string keys. A null orders after
   * every present value. Descending flips present values and still puts nulls last. The last key
   * keeps input order. Output kind is the child's kind. The result is one partition. No spill.
   */
  case WideSort(child: PhysicalOp, keys: Vector[SortKey])

  /**
   * Drops `skip` rows, then keeps `count` rows, in the child's order. Zero skip is omitted from
   * the shape. Output kind is the child's kind. The result is one partition. There is no spill.
   */
  case WideLimit(child: PhysicalOp, count: Int, skip: Int = 0)

  /**
   * Left outer hash join of two wide rows on one int or long key. The right side is the build.
   * Each unmatched left row is kept once. A missing partner is invalid. A stored zero stays
   * present. A null key is dropped. Output kind is [[PhysicalOp.Kind.Columns]]. There is no spill.
   * Hash and broadcast are the same multiset.
   */
  case WideHashLeftJoin(left: PhysicalOp, right: PhysicalOp, leftKey: Int, rightKey: Int)

  /**
   * Left outer broadcast join of two wide rows. The right side is the build and is joined with
   * every left batch. Nulls follow [[WideHashLeftJoin]]. Output kind is
   * [[PhysicalOp.Kind.Columns]]. There is no spill.
   */
  case WideBroadcastLeftJoin(left: PhysicalOp, right: PhysicalOp, leftKey: Int, rightKey: Int)

object PhysicalOp:

  /**
   * Tag the builder stored on [[HashAggregate]].
   *
   * This is not derived from the child schema. An `[Int32, Int64]` child may still be
   * [[HashAggregateTag.IntHash]]. [[HashAggregateTag.IntLongSum]] is what the int-long aggregate
   * path stores.
   */
  enum HashAggregateTag:
    case IntHash
    case IntLongSum

  enum Kind:
    case Ints, Longs, Floats, Pairs, Triples, Strings, Bools, LongPairs, LongCounts, LongTriples,
      StringPairs, StringTriples, GroupedInts, GroupedStrings, GroupedLongs, LongOuter,
      StringOuter,
      CountSums,
      IntLongSums,
      GroupedIntLongs,
      LongCountSums,
      StringCountSums,
      IntLongTriples,
      IntLongOuter,
      Float32s,
      Columns

  /** Which value column [[JoinProbeSum]] adds. `Left` is the build side. */
  enum ProbeMeasure:
    case Left, Right

  /** Which logical child of a broadcast join fills the build table. */
  enum BuildSide:
    case Left, Right

  /**
   * `Element` is the single column, an int, a long, a double, a boolean, or a string, and its
   * shape label is `Filter`. `Row` is a predicate on both columns of a pair. `Key` and `Value`
   * name which pair column. The triple column slots select one of the three int columns in a join
   * result. `TripleRow` is a predicate on the whole `(Int, (Int, Int))` row.
   */
  enum Slot:
    case Element, Row, Key, Value, TripleKey, TripleLeftValue, TripleRightValue, TripleRow

    def label: String = this match
      case Element => "Filter"
      case Row => "FilterRow"
      case Slot.Key => "FilterKey"
      case Slot.Value => "FilterValue"
      case TripleKey => "FilterTripleKey"
      case TripleLeftValue => "FilterTripleLeftValue"
      case TripleRightValue => "FilterTripleRightValue"
      case TripleRow => "FilterTripleRow"
