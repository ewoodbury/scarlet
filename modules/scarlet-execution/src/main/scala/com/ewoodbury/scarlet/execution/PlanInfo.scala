package com.ewoodbury.scarlet.execution

import java.util.concurrent.atomic.AtomicInteger

import com.ewoodbury.scarlet.columnar.*
import com.ewoodbury.scarlet.core.Plan
import com.ewoodbury.scarlet.execution.schema.*

import PhysicalPlanner.{batchSize, shuffleWidth}

/**
 * Facts every family planner shares: partitioning and layout of a planned [[PhysicalOp]] (read by
 * the planner and by take), the binder that chooses one [[KernelChoice]] per parent before a
 * family planner builds it, and the root tag of a lowered tree.
 */
@SuppressWarnings(Array("org.wartremover.warts.Throw"))
private[execution] object PlanInfo:

  private[execution] def infoOf(op: PhysicalOp): PartitioningInfo = op match
    case PhysicalOp.Filter(child, _, _) => infoOf(child)
    case PhysicalOp.Project(child, _) => infoOf(child)
    case PhysicalOp.Pipeline(child, _) => infoOf(child)
    case union: PhysicalOp.Union =>
      PlanSort.info(union, infoOf, layoutOf(op.kind))
    case PhysicalOp.Dedupe(_) => hashed(op.kind)
    case column @ PhysicalOp.Column(child, _) =>
      infoOf(child).withoutPairDistribution.copy(layout = layoutOf(column.kind))
    case PhysicalOp.MapValue(child, _) => infoOf(child)
    case PhysicalOp.IntLongMapValue(child, _) => infoOf(child)
    case PhysicalOp.MapKey(child, _) => infoOf(child).withoutPairDistribution
    case PhysicalOp.Sort(
          _,
          SortForm.SortByIntKey | SortForm.SortByLongKey | SortForm.SortByIntLongKey,
        ) =>
      PlanSort.info(shuffleWidth, layoutOf(PhysicalOp.Kind.Pairs))
    case PhysicalOp.Sort(_, SortForm.SortByIntValueDesc | SortForm.SortByIntLongValueDesc) =>
      PlanSort.infoValueDesc(shuffleWidth, layoutOf(PhysicalOp.Kind.Pairs))
    case PhysicalOp.Sort(_, SortForm.SortByStringKey) =>
      PlanSort.info(shuffleWidth, layoutOf(PhysicalOp.Kind.StringPairs))
    case PhysicalOp.Sort(_, SortForm.SortByLongValueDesc) =>
      PlanSort.infoValueDesc(shuffleWidth, layoutOf(PhysicalOp.Kind.LongPairs))
    case PhysicalOp.Sort(_, SortForm.SortByStringValueDesc) =>
      PlanSort.infoValueDesc(shuffleWidth, layoutOf(PhysicalOp.Kind.StringPairs))
    case PhysicalOp.Agg(
          _,
          AggForm.HashAggregate(_) | AggForm.LongHashAggregate | AggForm.IntLongHashAggregate |
          AggForm.IntExtremum(_),
          _,
        ) =>
      hashed(PhysicalOp.Kind.Pairs)
    case PhysicalOp.Agg(_, AggForm.StringHashAggregate, _) =>
      hashed(PhysicalOp.Kind.StringPairs)
    case group @ PhysicalOp.Agg(_, AggForm.GroupByKey, _) =>
      hashed(group.kind)
    case PhysicalOp.Agg(child, AggForm.GroupedDecode, _) => infoOf(child)
    case count @ PhysicalOp.Agg(_, AggForm.CountByKey, _) =>
      hashed(count.kind)
    case PhysicalOp.Agg(_, AggForm.CountSum | AggForm.IntLongCountSum, _) =>
      hashed(PhysicalOp.Kind.CountSums)
    case PhysicalOp.Agg(_, AggForm.LongCountSum, _) =>
      hashed(PhysicalOp.Kind.LongCountSums)
    case PhysicalOp.Agg(_, AggForm.StringCountSum, _) =>
      hashed(PhysicalOp.Kind.StringCountSums)
    case PhysicalOp.WideFilter(child, _, _) => infoOf(child)
    case PhysicalOp.WideProject(child, _, _) => infoOf(child)
    case join: PhysicalOp.WideJoin =>
      if join.strategy.broadcast then
        narrow(Distribution.Unknown(1), layoutOf(PhysicalOp.Kind.Columns))
      else hashColumns(join.leftKey)
    case group: PhysicalOp.WideGroup =>
      hashColumns(group.key)
    case list: PhysicalOp.WideGroupList =>
      list.keys.headOption match
        case Some(key) => hashColumns(key)
        case None => narrow(Distribution.Unknown(1), layoutOf(PhysicalOp.Kind.Columns))
    case _: PhysicalOp.WideSort | _: PhysicalOp.WideLimit | _: PhysicalOp.WideDistinct |
        _: PhysicalOp.WideSetOp | _: PhysicalOp.WideWindow =>
      narrow(Distribution.Unknown(1), layoutOf(PhysicalOp.Kind.Columns))
    case _: PhysicalOp.JoinProbeSum =>
      hashed(PhysicalOp.Kind.IntLongSums)
    // The bridge marker runs as the wide `JoinedGroup` tree: one partition per shuffle bucket of
    // the join key, which is output column 0.
    case _: PhysicalOp.JoinAggBridge =>
      hashColumns(0)
    case PhysicalOp.Exchange(_) =>
      throw new IllegalStateException("exchange is only a child of aggregate or join")
    case PhysicalOp.Scan(kind, partitions) =>
      narrow(Distribution.Unknown(partitions.length), layoutOf(kind))
    case join =>
      PlanJoin.info(join, infoOf, layoutOf, hashed)

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private[execution] def stringResult(value: Any): String = value match
    case null => null
    case text: String => text
    case other =>
      throw new ColumnarFallback(
        s"columnar string map expected a String, found ${other.getClass.getName}",
      )

  def narrow(distribution: Distribution, chosen: Layout): PartitioningInfo =
    PartitioningInfo(distribution, OrderingTag.Unsorted, chosen)

  def hashed(kind: PhysicalOp.Kind): PartitioningInfo =
    PartitioningInfo(
      Distribution.Hash(shuffleWidth, PartitioningInfo.RowKeyOrdinals),
      OrderingTag.Unsorted,
      layoutOf(kind),
    )

  /** Hash-partitioned wide join output, keyed by the surviving left key ordinal. */
  private def hashColumns(key: Int): PartitioningInfo =
    PartitioningInfo(
      Distribution.Hash(shuffleWidth, Seq(key)),
      OrderingTag.Unsorted,
      layoutOf(PhysicalOp.Kind.Columns),
    )

  /** String plans name the dictionary layout. String pairs and string joins name their columns. */
  def layoutOf(kind: PhysicalOp.Kind): Layout = kind match
    case PhysicalOp.Kind.Strings => Layout.Utf8Dict(batchSize)
    case PhysicalOp.Kind.StringPairs => Layout.StringPair(batchSize)
    case PhysicalOp.Kind.StringTriples | PhysicalOp.Kind.StringOuter =>
      Layout.StringTriple(batchSize)
    case PhysicalOp.Kind.GroupedInts => Layout.GroupedInt(batchSize)
    case PhysicalOp.Kind.GroupedStrings =>
      Layout.GroupedString(batchSize)
    case PhysicalOp.Kind.GroupedLongs =>
      Layout.GroupedLong(batchSize)
    case PhysicalOp.Kind.GroupedIntLongs =>
      Layout.GroupedIntLong(batchSize)
    case _ => Layout.Columnar(batchSize)

  /* The binder: one kernel choice per parent, asked by the family planners before they build a
   * node. */
  /* Chooses a [[KernelChoice]] for one parent.
   *
   * The returned tag is a function of the child layout, the operator, the reducer witness, the
   * null policy, and inner or outer. [[chooseCallsForTest]] counts calls and does not change the
   * tag.
   * [[scala.None]] is a refusal. Refusal is not a tag. This does not build a
   * [[com.ewoodbury.scarlet.execution.PhysicalOp]]. [[AggregateBinding]] asks it after the peel.
   * [[com.ewoodbury.scarlet.execution.SortLowering]] asks it before building a typed sort.
   * [[com.ewoodbury.scarlet.execution.AggLower]],
   * [[com.ewoodbury.scarlet.execution.DistinctLowering]], and
   * [[com.ewoodbury.scarlet.execution.KeyValueLowering]] ask it before building `groupByKey`,
   * `distinct`, `keys`, and `values`. [[com.ewoodbury.scarlet.execution.UnionLowering]] asks it on
   * each child before it builds a union. [[com.ewoodbury.scarlet.execution.FilterBinding]] asks it
   * before it builds a filter. [[com.ewoodbury.scarlet.execution.ProjectBinding]] asks it before
   * it builds a same-type element project or pipeline.
   * [[com.ewoodbury.scarlet.execution.MapValueBinding]] asks it before it builds a same-type
   * `mapValues`. [[com.ewoodbury.scarlet.execution.IntLongMapBinding]] asks it before it builds an
   * int-to-long `mapValues`. The interpreter does not call it.
   *
   * [[NullAdmission.Refused]] means [[com.ewoodbury.scarlet.execution.ScanLowering]] would refuse
   * the source for nulls. The caller passes that policy. Nothing here reads a schema or classifies
   * rows. [[Side.Outer]] and [[NullPolicy.Absence]] are an outer join, and these aggregates refuse
   * it before a tag is chosen. A generic tuple map is not accepted. An `Int => Long` `mapValues`
   * does not ask [[Operator.MapValues]]. [[Operator.IntLongMapValue]] is that widening on an int
   * pair. [[KindTable.AssumedIntLong]] with either operator is [[scala.None]], including when the
   * reducer adds longs.
   *
   * An int inner join is three [[ColumnType.Int32]] columns, `(key, left, right)`. `countByKey` on
   * that layout is [[KernelChoice.CountThroughProbe]]. The join is not
   * [[KindTable.AssumedIntLong]].
   * `reduceByKey` on those three columns is [[scala.None]], including when the witness adds longs.
   * [[KindTable.AssumedIntLong]] is the project above the join. `countByKey` of it is
   * [[KernelChoice.CountByKey]]. It is [[KernelChoice.IntLongProjectSum]] only for
   * [[ReducerWitness.AddsLongs]]. */

  private val chooseCalls = new AtomicInteger

  /**
   * [[choose]] calls since [[resetChooseCallsForTest]]. A kind-only caller leaves this at zero.
   */
  private[execution] def chooseCallsForTest: Int = chooseCalls.get

  /** Clears [[chooseCallsForTest]]. */
  private[execution] def resetChooseCallsForTest(): Unit =
    chooseCalls.set(0)

  /**
   * Parent this binder is asked about.
   *
   * [[Operator.TupleMap]] is a generic tuple `map`. It is not accepted. [[Operator.MapValues]] is
   * a same-type `mapValues`. Int, long, and string pairs tag [[KernelChoice.MapValue]].
   * [[Operator.IntLongMapValue]] widens an int value to long and tags
   * [[KernelChoice.IntLongMapValue]] on an int pair. [[KindTable.AssumedIntLong]] is
   * [[scala.None]] for both map operators. The four sort cases are the typed sorts.
   * [[com.ewoodbury.scarlet.execution.SortLowering]] asks before it builds one.
   * [[Operator.GroupByKey]], [[Operator.Distinct]], [[Operator.Keys]], and [[Operator.Values]] are
   * the group family. [[Operator.Keys]] and [[Operator.Values]] both tag [[KernelChoice.Column]].
   * [[Operator.Union]] is one child of a concatenation. [[choose]] returns [[KernelChoice.Union]]
   * for any column layout, including an outer join.
   * [[com.ewoodbury.scarlet.execution.UnionLowering]] compares the two children.
   * [[Operator.Filter]], [[Operator.FilterKeys]], and [[Operator.FilterValues]] are the three
   * filter parents. Each one tags [[KernelChoice.Filter]] on a layout that parent already runs.
   * [[Operator.Project]] and [[Operator.Pipeline]] are a same-type element map. One column of int,
   * long, double, or string tags [[KernelChoice.Project]] or [[KernelChoice.Pipeline]]. A boolean
   * column, a pair, and [[KindTable.AssumedIntLong]] are [[scala.None]].
   */
  enum Operator:
    case CountByKey, ReduceByKey, CountSumByKey, MapValues, IntLongMapValue, TupleMap
    case SortByIntKey, SortByIntValueDesc, SortByLongKey, SortByStringKey
    case GroupByKey, Distinct, Keys, Values
    case Filter, FilterKeys, FilterValues
    case Project, Pipeline
    case Union
    case SortByLongValueDesc, SortByStringValueDesc
    case ExtremumByKey

  /**
   * Reducer witness the caller already computed.
   *
   * [[ReducerWitness.AddsLongs]] is the only witness that selects
   * [[KernelChoice.IntLongProjectSum]]. Pair aggregates do not read the witness. This does not
   * call the reducer.
   */
  enum ReducerWitness:
    case AddsLongs, Other, NotApplicable, NotLongs

  /** Inner input, or an outer join whose missing partner is [[NullPolicy.Absence]]. */
  enum Side:
    case Inner, Outer

  /**
   * Null policy of the source.
   *
   * [[NullAdmission.Refused]] is not a column policy.
   * [[com.ewoodbury.scarlet.execution.ScanLowering]] would refuse that source for nulls, and the
   * caller passes the fact in.
   */
  enum NullAdmission:
    case Policy(policy: NullPolicy)
    case Refused

  /**
   * Tag for `operator` on `layout`, or [[scala.None]].
   *
   * `layout` is the child columns. `reducer` is the witness result. `nulls` is the source policy,
   * including a scan the classifier would refuse. `side` is inner or outer.
   */
  def choose(
      layout: Vector[ColumnLayout],
      operator: Operator,
      reducer: ReducerWitness,
      nulls: NullAdmission,
      side: Side,
  ): Option[KernelChoice] =
    val _ = chooseCalls.incrementAndGet()
    // Each union child asks here. Absence is a real outer-join column, so this parent is not
    // [[declined]]. [[UnionLowering]] compares the two layouts and the kinds the kernel can run.
    operator match
      case Operator.Union => Some(KernelChoice.Union)
      case _ =>
        if declined(operator, layout, nulls, side) then None
        else tagFor(layout, operator, reducer)

  /**
   * [[choose]] on the columns of `child`.
   *
   * An opaque child is [[scala.None]] and does not call [[choose]]. [[Output.IntLongPairs]] does
   * not call [[choose]] either: those columns equal [[KindTable.AssumedIntLong]] when both are
   * nullable, and feeding them here would tag a count or a project sum. Keys and values of that
   * widening are [[KernelChoice.Column]]. `countSumByKey` is [[KernelChoice.CountSum]]. Every
   * other operator on it stays [[scala.None]]. [[AggregateBinding]] asks the triple-project layout
   * on its own. The reducer witness is not an input for `groupByKey`, `distinct`, `keys`, or
   * `values`.
   */
  private[execution] def asked(child: PhysicalOp, operator: Operator): Option[KernelChoice] =
    val bound = PlanInfo.Bound.of(child, Vector.empty, ReducerWitness.NotApplicable)
    bound.output match
      case Output.Columns(columns) =>
        choose(
          columns,
          operator,
          ReducerWitness.NotApplicable,
          PlanInfo.Bound.nulls(bound),
          PlanInfo.Bound.side(bound),
        )
      case Output.IntLongPairs(_) =>
        operator match
          case Operator.Keys | Operator.Values => Some(KernelChoice.Column)
          case Operator.CountSumByKey => Some(KernelChoice.CountSum)
          case _ => None
      case Output.Opaque(_) => None

  /**
   * Parents that have no tag, an outer side, or a null policy the kernels do not run.
   *
   * [[Operator.MapValues]] on [[KindTable.AssumedIntLong]] is [[scala.None]] in [[intLong]], so it
   * is not [[KernelChoice.IntLongProjectSum]]. A generic tuple map is not a parent this binder
   * accepts, so no tag is built for it.
   */
  private def declined(
      operator: Operator,
      layout: Vector[ColumnLayout],
      nulls: NullAdmission,
      side: Side,
  ): Boolean =
    operator match
      case Operator.TupleMap => true
      case Operator.Union => false
      case Operator.Filter =>
        false
      case Operator.CountByKey | Operator.ReduceByKey | Operator.CountSumByKey |
          Operator.SortByIntKey | Operator.SortByIntValueDesc | Operator.SortByLongKey |
          Operator.SortByStringKey | Operator.SortByLongValueDesc |
          Operator.SortByStringValueDesc | Operator.GroupByKey | Operator.Distinct |
          Operator.Keys | Operator.Values | Operator.FilterKeys | Operator.FilterValues |
          Operator.Project | Operator.Pipeline | Operator.MapValues | Operator.IntLongMapValue |
          Operator.ExtremumByKey =>
        outer(side) || refused(nulls) || layout.exists(absent)

  private def refused(nulls: NullAdmission): Boolean = nulls match
    case NullAdmission.Refused => true
    case NullAdmission.Policy(NullPolicy.Absence) => true
    case NullAdmission.Policy(NullPolicy.Present) => false
    case NullAdmission.Policy(NullPolicy.Nullable) => false

  private def outer(side: Side): Boolean = side match
    case Side.Outer => true
    case Side.Inner => false

  private def absent(column: ColumnLayout): Boolean = column.nullPolicy match
    case NullPolicy.Absence => true
    case NullPolicy.Present | NullPolicy.Nullable => false

  /**
   * Pair layouts the kernels already run, `countByKey` or long addition on
   * [[KindTable.AssumedIntLong]], or [[KernelChoice.CountThroughProbe]] on an int inner join.
   *
   * The join arm is three columns. It is not the two-column project above that join.
   */
  private def tagFor(
      layout: Vector[ColumnLayout],
      operator: Operator,
      reducer: ReducerWitness,
  ): Option[KernelChoice] =
    // A whole-row filter on three int columns is [[KernelChoice.Filter]], not a count through
    // the probe. `filterKeys` and `filterValues` on that layout are [[scala.None]]: an
    // unprojected join is not a pair slot. [[KindTable.AssumedIntLong]] still goes to [[intLong]]
    // first, so a filter there is [[scala.None]]. The one slot above that project is kept
    // outside this match. A same-type element map is [[KernelChoice.Project]] or
    // [[KernelChoice.Pipeline]] on one int, long, double, or string column. A float map is
    // [[KernelChoice.Project]] on one float column. It is not a filter
    // and not a count through the probe.
    if assumedIntLong(layout) then PlanAggregate.intLong(operator, reducer)
    else if PlanNarrow.filterParent(operator) then PlanNarrow.filterChoice(layout, operator)
    else if PlanNarrow.projectParent(operator) then PlanNarrow.projectChoice(layout, operator)
    else if PlanJoin.intJoin(layout) then PlanJoin.probeCountTag(operator)
    else pair(layout.map(_.columnType), operator)

  private def assumedIntLong(layout: Vector[ColumnLayout]): Boolean =
    KindTable.AssumedIntLong match
      case Output.Columns(columns) => sameColumns(layout, columns)
      case Output.IntLongPairs(_) | Output.Opaque(_) => false

  private def sameColumns(left: Vector[ColumnLayout], right: Vector[ColumnLayout]): Boolean =
    (left, right) match
      case (Vector(leftKey, leftValue), Vector(rightKey, rightValue)) =>
        sameColumn(leftKey, rightKey) && sameColumn(leftValue, rightValue)
      case _ =>
        false

  private def sameColumn(left: ColumnLayout, right: ColumnLayout): Boolean =
    sameType(left.columnType, right.columnType) &&
      samePolicy(left.nullPolicy, right.nullPolicy)

  private def sameType(left: ColumnType, right: ColumnType): Boolean = (left, right) match
    case (ColumnType.Int32, ColumnType.Int32) | (ColumnType.Int64, ColumnType.Int64) |
        (ColumnType.Float64, ColumnType.Float64) | (ColumnType.Float32, ColumnType.Float32) |
        (ColumnType.Bool, ColumnType.Bool) | (ColumnType.Utf8Dict, ColumnType.Utf8Dict) =>
      true
    case _ =>
      false

  private def samePolicy(left: NullPolicy, right: NullPolicy): Boolean = (left, right) match
    case (NullPolicy.Present, NullPolicy.Present) | (NullPolicy.Nullable, NullPolicy.Nullable) |
        (NullPolicy.Absence, NullPolicy.Absence) =>
      true
    case _ =>
      false

  /**
   * `(Int32, Int32)`, `(Int64, Int64)`, and `(Utf8Dict, Int32)` under `Present` or `Nullable`.
   * Those are the policies the count, reduce, typed-sort, group, key, value, and same-type
   * `mapValues` kernels already accept. A sort, group, key, value, or `mapValues` on another pair
   * is [[scala.None]]. `distinct` is one [[ColumnType.Int32]], [[ColumnType.Int64]],
   * [[ColumnType.Float64]], or [[ColumnType.Utf8Dict]] column. [[NullPolicy.Absence]] never
   * reaches this match. [[KindTable.AssumedIntLong]] does not reach this match.
   */
  private def pair(types: Vector[ColumnType], operator: Operator): Option[KernelChoice] =
    operator match
      case Operator.CountByKey | Operator.ReduceByKey | Operator.CountSumByKey |
          Operator.ExtremumByKey | Operator.GroupByKey | Operator.Keys | Operator.Values =>
        PlanAggregate.pairAggregate(types, operator)
      case Operator.SortByIntKey | Operator.SortByIntValueDesc | Operator.SortByLongKey |
          Operator.SortByStringKey | Operator.SortByLongValueDesc |
          Operator.SortByStringValueDesc | Operator.Distinct =>
        PlanSort.pairSort(types, operator)
      case Operator.MapValues | Operator.IntLongMapValue => PlanNarrow.pairNarrow(types, operator)
      case Operator.TupleMap | Operator.Filter | Operator.FilterKeys | Operator.FilterValues |
          Operator.Project | Operator.Pipeline | Operator.Union =>
        None

  /**
   * One node a parent reads.
   *
   * `output` is [[KindTable.known]] of `op`. It is not an input to
   * [[com.ewoodbury.scarlet.execution.KindTable]] or to `op.schema`. `kernel` is [[PlanInfo.tag]]
   * of `op`. `selection` is the compiled slot steps, or empty. `reducer` is the witness for this
   * node, or [[ReducerWitness.NotApplicable]].
   *
   * A hash, broadcast, or sort-merge join reports three columns: key, left, and right. An outer
   * join marks the missing value [[NullPolicy.Absence]]. A triple [[PhysicalOp.Project]] reports
   * [[KindTable.AssumedIntLong]], which is the aggregate's `(Int32, Int64)` input. That project is
   * not the join.
   */
  final case class Bound(
      op: PhysicalOp,
      output: Output,
      kernel: KernelChoice,
      selection: Vector[Selection.Step],
      reducer: ReducerWitness,
  )

  object Bound:

    /** `output` and `kernel` come from `op`. This does not lower a plan. */
    def of(
        op: PhysicalOp,
        selection: Vector[Selection.Step],
        reducer: ReducerWitness,
    ): Bound =
      Bound(op, KindTable.known(op), PlanInfo.tag(op), selection, reducer)

    /**
     * Null policy stored on `bound`.
     *
     * [[NullAdmission.Refused]] is an opaque child. A lowered join carries [[NullPolicy]] on its
     * columns. [[NullPolicy.Absence]] is an outer partner.
     */
    def nulls(bound: Bound): NullAdmission = bound.output match
      case Output.Columns(columns) => NullAdmission.Policy(policy(columns))
      case Output.IntLongPairs(columns) => NullAdmission.Policy(policy(columns))
      case Output.Opaque(_) => NullAdmission.Refused

    /** [[Side.Outer]] when a column is [[NullPolicy.Absence]]. */
    def side(bound: Bound): Side = bound.output match
      case Output.Columns(columns) if columns.exists(absent) => Side.Outer
      case Output.IntLongPairs(columns) if columns.exists(absent) => Side.Outer
      case Output.Columns(_) | Output.IntLongPairs(_) | Output.Opaque(_) => Side.Inner

    private def policy(columns: Vector[ColumnLayout]): NullPolicy =
      if (columns.exists(absent)) then NullPolicy.Absence
      else if (columns.nonEmpty && columns.forall(present)) then NullPolicy.Present
      else NullPolicy.Nullable

    private def absent(column: ColumnLayout): Boolean = column.nullPolicy match
      case NullPolicy.Absence => true
      case NullPolicy.Present | NullPolicy.Nullable => false

    private def present(column: ColumnLayout): Boolean = column.nullPolicy match
      case NullPolicy.Present => true
      case NullPolicy.Nullable | NullPolicy.Absence => false

  /** Lowered root and the tag for that root. */
  final case class Described(root: PhysicalOp, choice: KernelChoice)

  def describe(plan: Plan[_], query: QueryContext): Option[Described] =
    PhysicalPlanner.lower(plan, query).map { root =>
      Described(root, rootChoice(root))
    }

  /**
   * Tag an already lowered root.
   *
   * Same match as [[describe]]. Does not call [[PhysicalPlanner.lower]], so a parent can compare a
   * binder tag while it is itself inside that lower.
   */
  private[execution] def tag(root: PhysicalOp): KernelChoice = rootChoice(root)

  /**
   * Tag `root`. A hash aggregate reports the tag its builder stored.
   * [[PhysicalOp.HashAggregateTag.IntHash]] is [[KernelChoice.IntHashAggregate]] even when the
   * child schema is `[Int32, Int64]`. [[PhysicalOp.HashAggregateTag.IntLongSum]] is
   * [[KernelChoice.IntLongProjectSum]]. A count whose child is an int hash join is
   * [[KernelChoice.CountThroughProbe]]. Every other root keeps its class name. The distinct class
   * is [[PhysicalOp.Dedupe]].
   */
  private def rootChoice(root: PhysicalOp): KernelChoice = root match
    case PhysicalOp.Agg(_, AggForm.HashAggregate(tag), _) =>
      tag match
        case PhysicalOp.HashAggregateTag.IntHash => KernelChoice.IntHashAggregate
        case PhysicalOp.HashAggregateTag.IntLongSum => KernelChoice.IntLongProjectSum
    case PhysicalOp.Agg(
          PhysicalOp.TypedJoin(_, _, KernelChoice.HashJoin, _, _),
          AggForm.CountByKey,
          _,
        ) =>
      KernelChoice.CountThroughProbe
    case PhysicalOp.Agg(_, AggForm.LongHashAggregate, _) => KernelChoice.LongHashAggregate
    case PhysicalOp.Agg(_, AggForm.IntLongHashAggregate, _) => KernelChoice.IntLongHashAggregate
    case PhysicalOp.Agg(_, AggForm.StringHashAggregate, _) => KernelChoice.StringHashAggregate
    case PhysicalOp.Agg(_, AggForm.CountByKey, _) => KernelChoice.CountByKey
    case PhysicalOp.Agg(_, AggForm.CountSum, _) | PhysicalOp.Agg(_, AggForm.LongCountSum, _) |
        PhysicalOp.Agg(_, AggForm.StringCountSum, _) |
        PhysicalOp.Agg(_, AggForm.IntLongCountSum, _) =>
      KernelChoice.CountSum
    case _: PhysicalOp.JoinProbeSum => KernelChoice.JoinProbeSum
    case _: PhysicalOp.JoinAggBridge => KernelChoice.JoinAggBridge
    case PhysicalOp.Sort(_, SortForm.SortByIntKey) => KernelChoice.SortByIntKey
    case PhysicalOp.Sort(_, SortForm.SortByIntValueDesc) => KernelChoice.SortByIntValueDesc
    case PhysicalOp.Sort(_, SortForm.SortByLongKey) => KernelChoice.SortByLongKey
    case PhysicalOp.Sort(_, SortForm.SortByStringKey) => KernelChoice.SortByStringKey
    case PhysicalOp.Sort(_, SortForm.SortByLongValueDesc) => KernelChoice.SortByLongValueDesc
    case PhysicalOp.Sort(_, SortForm.SortByStringValueDesc) => KernelChoice.SortByStringValueDesc
    case PhysicalOp.Sort(_, SortForm.SortByIntLongKey) => KernelChoice.SortByIntLongKey
    case PhysicalOp.Sort(_, SortForm.SortByIntLongValueDesc) => KernelChoice.SortByIntLongValueDesc
    case PhysicalOp.Agg(_, AggForm.GroupByKey, _) => KernelChoice.GroupByKey
    case PhysicalOp.Agg(_, AggForm.GroupedDecode, _) => KernelChoice.GroupedDecode
    case _: PhysicalOp.Dedupe => KernelChoice.Dedupe
    case PhysicalOp.TypedJoin(_, _, choice, _, _) => choice
    case _: PhysicalOp.Scan => KernelChoice.Scan
    case _: PhysicalOp.Filter => KernelChoice.Filter
    case _: PhysicalOp.Project => KernelChoice.Project
    case _: PhysicalOp.Column => KernelChoice.Column
    case _: PhysicalOp.MapValue => KernelChoice.MapValue
    case _: PhysicalOp.IntLongMapValue => KernelChoice.IntLongMapValue
    case _: PhysicalOp.MapKey => KernelChoice.MapKey
    case _: PhysicalOp.Pipeline => KernelChoice.Pipeline
    case _: PhysicalOp.Union => KernelChoice.Union
    case _: PhysicalOp.Exchange => KernelChoice.Exchange
    case PhysicalOp.Agg(_, AggForm.IntExtremum(_), _) => KernelChoice.IntExtremum
    case _: PhysicalOp.WideFilter => KernelChoice.Filter
    case _: PhysicalOp.WideProject => KernelChoice.Project
    case PhysicalOp.WideJoin(_, _, _, _, strategy) =>
      if strategy.broadcast then KernelChoice.BroadcastJoin else KernelChoice.HashJoin
    case _: PhysicalOp.WideGroup | _: PhysicalOp.WideGroupList =>
      KernelChoice.IntHashAggregate
    case _: PhysicalOp.WideSort => KernelChoice.SortByLongKey
    case _: PhysicalOp.WideLimit => KernelChoice.Project
    case _: PhysicalOp.WideDistinct => KernelChoice.Dedupe
    case _: PhysicalOp.WideSetOp => KernelChoice.Dedupe
    case _: PhysicalOp.WideWindow => KernelChoice.SortByLongKey
