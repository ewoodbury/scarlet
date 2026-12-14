package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.LogicalType
import com.ewoodbury.scarlet.core.{TypedJoin as _, *}
import com.ewoodbury.scarlet.execution.schema.KernelChoice

/**
 * One columnar operator, lowered from a logical [[com.ewoodbury.scarlet.core.Plan]].
 *
 * A narrow node carries its user function: [[PhysicalOp.Filter]] its predicate,
 * [[PhysicalOp.MapValue]], [[PhysicalOp.IntLongMapValue]] and [[PhysicalOp.MapKey]] their mapper.
 * Shapes do not print them. Other user functions stay on the logical plan. A straight int, long,
 * float, or string filter/project chain can be one [[PhysicalOp.Pipeline]] node. A boolean filter
 * chain is one [[PhysicalOp.Filter]] per step. Other filters and projects remain one node per
 * step. [[PhysicalOp.Project]] and `Pipeline` keep the child kind. [[PhysicalOp.Column]] narrows
 * an int or long pair to one column and shares its arrays. [[PhysicalOp.MapValue]] rewrites an int
 * or long value and keeps the pair. [[AggForm.GroupedDecode]] is one map directly above
 * [[AggForm.GroupByKey]]. The function stays on the logical plan. Execution decodes the grouped
 * batch once and applies it to each `(K, Iterable[V])`. [[PhysicalOp.Exchange]] sits under
 * [[PhysicalOp.Agg]] and on each side of a shuffled [[PhysicalOp.TypedJoin]]. Those kernels
 * perform the shuffle. Interpreting the boundary on its own does not. A broadcast
 * [[PhysicalOp.TypedJoin]] has no exchange. [[PhysicalOp.BuildSide]] chooses which child of an
 * inner broadcast join is built. The planner records the right child. Hash and broadcast do not
 * spill. Sort-merge runs in memory and throws instead of spilling.
 */
enum PhysicalOp:
  case Scan(sourceKind: PhysicalOp.Kind, partitions: Seq[Partition[_]])
  case Filter(child: PhysicalOp, slot: PhysicalOp.Slot, predicate: AnyRef)
  case Project(child: PhysicalOp, fn: AnyRef)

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
  case MapValue(child: PhysicalOp, fn: AnyRef)

  /**
   * `mapValues` whose int value becomes a long. Kind stays the child's kind. The schema is
   * `[Int32, Int64]`. That layout is not the triple-project assumption.
   */
  case IntLongMapValue(child: PhysicalOp, fn: AnyRef)

  /**
   * `mapIntKey` rewrites column 0. Kind stays [[PhysicalOp.Kind.Pairs]]. A null key stays null and
   * the function is not called. The plan node is the witness. The function is not inspected.
   */
  case MapKey(child: PhysicalOp, fn: Int => Int)

  /**
   * An element pipeline of `steps`, the outer consecutive logical FilterOp/MapOp nodes, innermost
   * first. The node carries their functions, so interpretation does not read them from Plan.
   */
  case Pipeline(child: PhysicalOp, steps: List[PlanNarrow.ElementStep])

  /** Concatenation of two same-kind inputs. Ordering is unknown; both sides are encoded. */
  case Union(left: PhysicalOp, right: PhysicalOp)

  /**
   * Whole-row distinct of a wide column tree. One row per distinct tuple, first-seen order. Nulls
   * in a column compare equal.
   */
  case WideDistinct(child: PhysicalOp)

  /**
   * Left rows of a wide column tree that also appear on the right, or that do not. Distinct keeps
   * the first left copy. `all` keeps one copy per matching pair or subtracts multiplicities. Nulls
   * in a column compare equal. Output is one partition.
   */
  case WideSetOp(left: PhysicalOp, right: PhysicalOp, all: Boolean, intersect: Boolean)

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
   * One typed aggregate. [[AggForm]] names the kernel. The shape printer uses that name. The kind
   * is the logical aggregate, reduce function included; the keys of a groupByKey are a count form
   * with the group kind. Wide SQL groups stay [[WideGroup]] and [[WideGroupList]].
   */
  case Agg(child: PhysicalOp, form: AggForm, aggKind: AggKind)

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
      hint: Option[Plan.JoinStrategy],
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
   * A typed join-then-sum that runs as the wide `JoinedGroup` form behind
   * [[com.ewoodbury.scarlet.core.ScarletConf.joinAggBridge]]. `rel` is `Optimize.simplify` of the
   * bridge's rewritten tree: a project of a join of two per-side aggregates with output columns
   * `(k, count, sum)`. `sides` are the two side plans, filters included. The action runs each side
   * plan, encodes its int-pair partitions as a two-column `(k, v)` wide source, runs `rel` over
   * the two sources, and decodes the key column and the `sum` column as `(Int, Long)` rows. A
   * count is the number of groups. Output kind is [[PhysicalOp.Kind.IntLongSums]] and the decoded
   * rows are the published pairs; the wide tree itself is not a child of this node.
   */
  case JoinAggBridge(rel: Rel, sides: Vector[Plan[?]])

  /**
   * A typed sort. The kernel is [[SortForm]]. The shape string is that form's name and the child.
   * A wide SQL sort is [[WideSort]], not this node.
   */
  case Sort(child: PhysicalOp, form: SortForm)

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

  def kind: PhysicalOp.Kind = KindTable.kindOf(this)

  /**
   * Output columns. [[kind]] stays the admission enum. A [[Project]] whose child kind is
   * [[PhysicalOp.Kind.Triples]] reports `[Int32, Int64]`.
   */
  def schema: IndexedSeq[LogicalType] = KindTable.schemaOf(this)

  /**
   * An int inner join, or a filter or project stacked on one. An outer join is a triple batch with
   * an absent side, so a whole-row filter or a map on it stays on the row path.
   */
  def isInnerTriple: Boolean = this match
    case TypedJoin(_, _, choice, _, _) if JoinNode.intInner(choice) => true
    case Filter(child, _, _) => child.isInnerTriple
    case Project(child, _) => child.isInnerTriple
    case _ => false

  /**
   * A null value can ride along. A whole-row filter or a map above an inner join still wants that
   * bit. A slot filter does not: its kernel rejects a null component.
   */
  def keepsTripleAbsence: Boolean = this match
    case TypedJoin(_, _, choice, _, _) if JoinNode.intInner(choice) => true
    case Filter(child, PhysicalOp.Slot.TripleRow, _) => child.keepsTripleAbsence
    case Project(child, _) => child.keepsTripleAbsence
    case _ => false

  /**
   * Root of a whole-row filter or a map. [[RunColumns.interpret]] asks the join to keep null
   * values only for this root. A bare join stays on the unboxing encode.
   */
  def requestsTripleAbsence: Boolean = this match
    case Project(child, _) => child.keepsTripleAbsence
    case Filter(child, PhysicalOp.Slot.TripleRow, _) => child.keepsTripleAbsence
    case _ => false

  /** Operator nesting, without data. */
  def shape: String = PhysicalOpShape.of(this)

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
   * Wide hash or broadcast join of two wide rows on one int or long key. The right side is the
   * build: a hash join reads both exchanges, a broadcast join replays the local right side against
   * every left batch. An inner join keeps matching keys and a null payload stays. A left join
   * keeps each unmatched left row once and leaves its partner absent; a missing partner is
   * invalid, and a stored zero stays present. A null key is dropped in both. Hash and broadcast
   * are the same multiset. Output kind is [[PhysicalOp.Kind.Columns]]. There is no spill.
   */
  case WideJoin(
      left: PhysicalOp,
      right: PhysicalOp,
      leftKey: Int,
      rightKey: Int,
      strategy: WideJoinKind,
  )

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

object PhysicalOp:

  /**
   * Tag the builder stored on [[AggForm.HashAggregate]].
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
