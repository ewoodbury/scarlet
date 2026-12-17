package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.LogicalType
import com.ewoodbury.scarlet.core.AggKind
import com.ewoodbury.scarlet.execution.PlanInfo.Operator
import com.ewoodbury.scarlet.execution.schema.{
  ColumnLayout,
  ColumnType,
  KernelChoice,
  NullPolicy,
  Output,
}

import PhysicalOp.*

/**
 * One kind table for [[PhysicalOp]]: its output [[PhysicalOp.Kind]] ([[kindOf]]), its schema
 * ([[schemaOf]], [[ofKind]]), the columns it already determines ([[known]]), and the run arm a
 * kind selects (pair, count, distinct, map-value, and reduce arms). Each answer reads the node
 * alone and never lowers.
 */
@SuppressWarnings(Array("org.wartremover.warts.Throw"))
private[execution] object KindTable:

  def kindOf(op: PhysicalOp): PhysicalOp.Kind = op match
    case Scan(sourceKind, _) => sourceKind
    case Filter(child, _, _) => child.kind
    case Project(child, _) => child.kind
    case Pipeline(child, _) => child.kind
    case Union(left, _) => left.kind
    case WideDistinct(child) => child.kind
    case WideSetOp(left, _, _, _) => left.kind
    case WideWindow(child, _, _, _, _) => child.kind
    case Dedupe(child) => child.kind
    case Exchange(child) => child.kind
    case Column(child, ordinal) =>
      if (IntLongParents.widened(child)) then
        if (ordinal == 0) then PhysicalOp.Kind.Ints else PhysicalOp.Kind.Longs
      else
        child.kind match
          case PhysicalOp.Kind.LongPairs => PhysicalOp.Kind.Longs
          case PhysicalOp.Kind.LongCounts if ordinal == 0 => PhysicalOp.Kind.Longs
          case PhysicalOp.Kind.StringPairs if ordinal == 0 => PhysicalOp.Kind.Strings
          case PhysicalOp.Kind.StringPairs => PhysicalOp.Kind.Ints
          // The keys pick over a typed long-pair count reads its `Int64` key column.
          case PhysicalOp.Kind.Columns if CountByGroup.longKeyed(child) && ordinal == 0 =>
            PhysicalOp.Kind.Longs
          case _ => PhysicalOp.Kind.Ints
    case MapValue(child, _) =>
      child.kind match
        case PhysicalOp.Kind.LongPairs => PhysicalOp.Kind.LongPairs
        case PhysicalOp.Kind.StringPairs => PhysicalOp.Kind.StringPairs
        case _ => PhysicalOp.Kind.Pairs
    case IntLongMapValue(child, _) => child.kind
    case MapKey(_, _) => PhysicalOp.Kind.Pairs
    case Sort(_, SortForm.SortByIntKey | SortForm.SortByIntValueDesc) =>
      PhysicalOp.Kind.Pairs
    case Sort(_, SortForm.SortByLongKey | SortForm.SortByLongValueDesc) =>
      PhysicalOp.Kind.LongPairs
    case Sort(_, SortForm.SortByStringKey | SortForm.SortByStringValueDesc) =>
      PhysicalOp.Kind.StringPairs
    case Agg(_, AggForm.HashAggregate(_), _) => PhysicalOp.Kind.Pairs
    case Agg(_, AggForm.LongHashAggregate, _) => PhysicalOp.Kind.LongPairs
    case Agg(_, AggForm.StringHashAggregate, _) => PhysicalOp.Kind.StringPairs
    case Agg(child, AggForm.GroupByKey, _)
        if isIntLong(child.schema) && (child.kind eq PhysicalOp.Kind.Pairs) =>
      PhysicalOp.Kind.GroupedIntLongs
    case Agg(child, AggForm.GroupByKey, _) =>
      child.kind match
        case PhysicalOp.Kind.Pairs => PhysicalOp.Kind.GroupedInts
        case PhysicalOp.Kind.StringPairs => PhysicalOp.Kind.GroupedStrings
        case PhysicalOp.Kind.LongPairs => PhysicalOp.Kind.GroupedLongs
        case other =>
          throw new IllegalStateException(
            s"groupByKey column is $other, expected int, long, or string pairs",
          )
    case Agg(child, AggForm.GroupedDecode, _) => child.kind
    case Agg(TypedJoin(_, _, KernelChoice.HashJoin, _, _), AggForm.CountByKey, _) =>
      PhysicalOp.Kind.Pairs
    case Agg(child, AggForm.CountByKey, _) =>
      if (isIntLong(child.schema)) then PhysicalOp.Kind.Pairs
      else
        child.kind match
          case PhysicalOp.Kind.Pairs => PhysicalOp.Kind.Pairs
          case PhysicalOp.Kind.LongPairs => PhysicalOp.Kind.LongCounts
          case PhysicalOp.Kind.StringPairs => PhysicalOp.Kind.StringPairs
          case other =>
            throw new IllegalStateException(
              s"countByKey column is $other, expected int, long, or string pairs",
            )
    case Agg(_, AggForm.CountSum, _) => PhysicalOp.Kind.CountSums
    case Agg(_, AggForm.IntExtremum(_), _) => PhysicalOp.Kind.Pairs
    case Agg(_, AggForm.LongCountSum, _) => PhysicalOp.Kind.LongCountSums
    case Agg(_, AggForm.StringCountSum, _) => PhysicalOp.Kind.StringCountSums
    case Agg(_, AggForm.IntLongHashAggregate, _) => PhysicalOp.Kind.Pairs
    case Agg(_, AggForm.IntLongCountSum, _) => PhysicalOp.Kind.CountSums
    case Sort(_, SortForm.SortByIntLongKey | SortForm.SortByIntLongValueDesc) =>
      PhysicalOp.Kind.Pairs
    case TypedJoin(_, _, choice, _, _) => JoinNode.outputKind(choice)
    case JoinProbeSum(_, _, _) => PhysicalOp.Kind.IntLongSums
    case WideFilter(child, _, _) => child.kind
    case WideProject(child, _, _) => child.kind
    case WideSort(child, _) => child.kind
    case WideLimit(child, _, _) => child.kind
    case WideJoin(_, _, _, _, _) | WideGroup(_, _, _, _, _, _) | WideGroupList(_, _, _) =>
      PhysicalOp.Kind.Columns

  val IntLong: IndexedSeq[LogicalType] = Vector(LogicalType.Int32, LogicalType.Int64)

  def isIntLong(schema: IndexedSeq[LogicalType]): Boolean =
    val types = schema.iterator
    types.hasNext && isInt32(types.next()) && types.hasNext && isInt64(types.next()) &&
    !types.hasNext

  /** A triple [[PhysicalOp.Project]]. Its schema is [[IntLong]]. A filter of one is not. */
  def isIntLongProject(op: PhysicalOp): Boolean = op match
    case PhysicalOp.Project(_, _) if isIntLong(schemaOf(op)) => true
    case _ => false

  def schemaOf(op: PhysicalOp): IndexedSeq[LogicalType] = op match
    case PhysicalOp.Project(child, _) if isTriples(child) =>
      IntLong
    case PhysicalOp.Filter(child, _, _) =>
      schemaOf(child)
    case PhysicalOp.Exchange(child) =>
      schemaOf(child)
    case PhysicalOp.Agg(child, AggForm.HashAggregate(_), _) if isIntLong(schemaOf(child)) =>
      IntLong
    case _: PhysicalOp.IntLongMapValue =>
      IntLong
    case PhysicalOp.MapValue(child, _) if IntLongParents.widened(child) =>
      IntLong
    case PhysicalOp.Agg(_, AggForm.IntLongHashAggregate, _) |
        PhysicalOp.Sort(_, SortForm.SortByIntLongKey) |
        PhysicalOp.Sort(_, SortForm.SortByIntLongValueDesc) =>
      IntLong
    case other =>
      ofKind(other.kind)

  /**
   * True when the child schema is `[Int32, Int64]`.
   *
   * [[PlanInfo]] does not read this. The stored [[PhysicalOp.HashAggregateTag]] is the ledger
   * label. [[KindTable]] does not call this test. [[KindTable.countArm]] still calls [[isIntLong]]
   * on the output schema.
   */
  def isIntLongAggregate(op: PhysicalOp): Boolean = op match
    case PhysicalOp.Agg(child, AggForm.HashAggregate(_), _) if isIntLong(schemaOf(child)) => true
    case _ => false

  private def isTriples(op: PhysicalOp): Boolean = op.kind match
    case PhysicalOp.Kind.Triples => true
    case _ => false

  private def isInt32(tpe: LogicalType): Boolean = tpe match
    case LogicalType.Int32 => true
    case _ => false

  private def isInt64(tpe: LogicalType): Boolean = tpe match
    case LogicalType.Int64 => true
    case _ => false

  def ofKind(kind: PhysicalOp.Kind): IndexedSeq[LogicalType] = kind match
    case PhysicalOp.Kind.Ints => Vector(LogicalType.Int32)
    case PhysicalOp.Kind.Longs => Vector(LogicalType.Int64)
    case PhysicalOp.Kind.Floats => Vector(LogicalType.Float64)
    case PhysicalOp.Kind.Float32s => Vector(LogicalType.Float32)
    // A wide row's fields live on the partition, not on this enum.
    case PhysicalOp.Kind.Columns => Vector.empty
    case PhysicalOp.Kind.Bools => Vector(LogicalType.Bool)
    case PhysicalOp.Kind.Strings => Vector(LogicalType.Utf8Dict)
    case PhysicalOp.Kind.Pairs => Vector(LogicalType.Int32, LogicalType.Int32)
    case PhysicalOp.Kind.LongPairs => Vector(LogicalType.Int64, LogicalType.Int64)
    case PhysicalOp.Kind.StringPairs => Vector(LogicalType.Utf8Dict, LogicalType.Int32)
    case PhysicalOp.Kind.Triples =>
      Vector(LogicalType.Int32, LogicalType.Int32, LogicalType.Int32)
    case PhysicalOp.Kind.LongTriples | PhysicalOp.Kind.LongOuter =>
      Vector(LogicalType.Int64, LogicalType.Int64, LogicalType.Int64)
    case PhysicalOp.Kind.StringTriples | PhysicalOp.Kind.StringOuter =>
      Vector(LogicalType.Utf8Dict, LogicalType.Int32, LogicalType.Int32)
    case PhysicalOp.Kind.LongCounts => Vector(LogicalType.Int64, LogicalType.Int32)
    case PhysicalOp.Kind.CountSums =>
      Vector(LogicalType.Int32, LogicalType.Int64, LogicalType.Int64)
    case PhysicalOp.Kind.LongCountSums =>
      Vector(LogicalType.Int64, LogicalType.Int64, LogicalType.Int64)
    case PhysicalOp.Kind.StringCountSums =>
      Vector(LogicalType.Utf8Dict, LogicalType.Int64, LogicalType.Int64)
    case PhysicalOp.Kind.IntLongTriples | PhysicalOp.Kind.IntLongOuter =>
      Vector(LogicalType.Int32, LogicalType.Int64, LogicalType.Int64)
    case PhysicalOp.Kind.IntLongSums => IntLong
    case PhysicalOp.Kind.GroupedInts => Vector(LogicalType.Int32, LogicalType.Int32)
    case PhysicalOp.Kind.GroupedLongs => Vector(LogicalType.Int64, LogicalType.Int64)
    case PhysicalOp.Kind.GroupedStrings => Vector(LogicalType.Utf8Dict, LogicalType.Int32)
    // Not a pair a parent can read. [[schema.KindTable.known]] of GroupByKey stays opaque.
    case PhysicalOp.Kind.GroupedIntLongs => IntLong

  /** `[Int32, Int64]` assumed for a project of triples. The function is not read. */
  val AssumedIntLong: Output =
    Output.Columns(
      Vector(
        ColumnLayout(ColumnType.Int32, NullPolicy.Nullable),
        ColumnLayout(ColumnType.Int64, NullPolicy.Nullable),
      ),
    )

  /**
   * Grouped values, not a pair of columns.
   *
   * [[PhysicalOp.Kind.GroupedInts]], [[PhysicalOp.Kind.GroupedLongs]],
   * [[PhysicalOp.Kind.GroupedStrings]], and [[PhysicalOp.Kind.GroupedIntLongs]] use the same two
   * types as int, long, string, and int-long pairs. Reporting those columns aliases the pair
   * layout, so a binder that reads [[known]] cannot tell a grouped child from a pair.
   * [[PhysicalOp.GroupedDecode]] already uses this reason: the case class determines a grouped
   * batch, and a parent cannot read it as columns. One opaque reason is that report. It does not
   * invent a column vector.
   */
  val Grouped: Output = Output.Opaque("grouped values")

  /**
   * `(Int32, Int64)` written by [[PhysicalOp.JoinProbeSum]]. Both columns are
   * [[NullPolicy.Present]].
   *
   * A null key is not a probe hit, and a null measured value adds as zero, so the case class does
   * not publish a null. [[AssumedIntLong]] is those same types under [[NullPolicy.Nullable]],
   * assumed for a triple [[PhysicalOp.Project]] whose function is not read. Both nodes have
   * physical schema `(Int32, Int64)`. Sharing [[AssumedIntLong]] would make a binder treat the
   * probe sum as that project. Present nulls keep the real columns and are not that alias.
   */
  val ProbeSum: Output =
    Output.Columns(
      Vector(
        ColumnLayout(ColumnType.Int32, NullPolicy.Present),
        ColumnLayout(ColumnType.Int64, NullPolicy.Present),
      ),
    )

  /** What `op` already determines. Does not call [[PhysicalPlanner.lower]]. */
  def known(op: PhysicalOp): Output = op match
    case PhysicalOp.Scan(PhysicalOp.Kind.Columns, _) =>
      Output.Opaque("wide row")
    case PhysicalOp.Scan(kind, _) =>
      columns(kind)
    case PhysicalOp.Filter(child, _, _) =>
      known(child)
    case PhysicalOp.Exchange(child) =>
      known(child)
    case PhysicalOp.Project(child, _) if triples(child) =>
      AssumedIntLong
    case PhysicalOp.Project(child, _) =>
      known(child)
    case PhysicalOp.MapKey(child, _) =>
      mapKey(child)
    case PhysicalOp.Agg(_, AggForm.GroupedDecode, _) =>
      Grouped
    case node: PhysicalOp.Pipeline =>
      columns(node.kind)
    case node: PhysicalOp.Union =>
      columns(node.kind)
    case node: PhysicalOp.Dedupe =>
      columns(node.kind)
    case node: PhysicalOp.Column =>
      columns(node.kind)
    case node: PhysicalOp.MapValue =>
      known(node.child) match
        case kept: Output.IntLongPairs => kept
        case _ => columns(node.kind)
    case PhysicalOp.IntLongMapValue(child, _) =>
      intLongPairs(child)
    case PhysicalOp.Agg(_, AggForm.GroupByKey, _) =>
      Grouped
    case node @ PhysicalOp.Agg(_, AggForm.CountByKey, _) =>
      columns(node.kind)
    case node @ PhysicalOp.Agg(_, AggForm.CountSum, _) =>
      columns(node.kind)
    case node @ PhysicalOp.Agg(_, AggForm.LongCountSum, _) =>
      columns(node.kind)
    case node @ PhysicalOp.Agg(_, AggForm.StringCountSum, _) =>
      columns(node.kind)
    case node @ PhysicalOp.Agg(_, AggForm.IntLongCountSum, _) =>
      columns(node.kind)
    case PhysicalOp.Agg(_, AggForm.IntLongHashAggregate, _) |
        PhysicalOp.Sort(_, SortForm.SortByIntLongKey) |
        PhysicalOp.Sort(_, SortForm.SortByIntLongValueDesc) =>
      Output.IntLongPairs(
        Vector(
          ColumnLayout(ColumnType.Int32, NullPolicy.Nullable),
          ColumnLayout(ColumnType.Int64, NullPolicy.Nullable),
        ),
      )
    case node @ PhysicalOp.Agg(_, AggForm.HashAggregate(_), _) =>
      columns(node.kind)
    case node @ PhysicalOp.Agg(_, AggForm.LongHashAggregate, _) =>
      columns(node.kind)
    case node @ PhysicalOp.Agg(_, AggForm.StringHashAggregate, _) =>
      columns(node.kind)
    case _: PhysicalOp.JoinProbeSum =>
      ProbeSum
    case node @ PhysicalOp.Sort(_, SortForm.SortByIntKey) =>
      columns(node.kind)
    case node @ PhysicalOp.Sort(_, SortForm.SortByIntValueDesc) =>
      columns(node.kind)
    case node @ PhysicalOp.Sort(_, SortForm.SortByLongKey) =>
      columns(node.kind)
    case node @ PhysicalOp.Sort(_, SortForm.SortByStringKey) =>
      columns(node.kind)
    case node @ PhysicalOp.Sort(_, SortForm.SortByLongValueDesc) =>
      columns(node.kind)
    case node @ PhysicalOp.Sort(_, SortForm.SortByStringValueDesc) =>
      columns(node.kind)
    // The side follows the stored choice. The kind stays the node's own kind.
    case node: PhysicalOp.TypedJoin =>
      val side = JoinNode.place(node.choice) match
        case PlanJoin.Place.Inner => MissingSide.Inner
        case PlanJoin.Place.Left => MissingSide.Left
        case PlanJoin.Place.Right => MissingSide.Right
        case PlanJoin.Place.Full => MissingSide.Full
      join(node.kind, side)
    case node @ PhysicalOp.Agg(_, AggForm.IntExtremum(_), _) =>
      columns(node.kind)
    case _: PhysicalOp.WideFilter | _: PhysicalOp.WideProject | _: PhysicalOp.WideJoin |
        _: PhysicalOp.WideGroup | _: PhysicalOp.WideGroupList | _: PhysicalOp.WideSort |
        _: PhysicalOp.WideLimit | _: PhysicalOp.WideDistinct | _: PhysicalOp.WideSetOp |
        _: PhysicalOp.WideWindow =>
      Output.Opaque("wide row")

  private def columns(kind: PhysicalOp.Kind): Output =
    Output.Columns(
      ofKind(kind).map { tpe =>
        ColumnLayout(columnType(tpe), NullPolicy.Nullable)
      }.toVector,
    )

  private def columnType(tpe: LogicalType): ColumnType = tpe match
    case LogicalType.Int32 => ColumnType.Int32
    case LogicalType.Int64 => ColumnType.Int64
    case LogicalType.Float64 => ColumnType.Float64
    case LogicalType.Bool => ColumnType.Bool
    case LogicalType.Utf8Dict => ColumnType.Utf8Dict
    case LogicalType.Float32 => ColumnType.Float32
    case LogicalType.Decimal(_, _) =>
      throw new IllegalArgumentException("decimal is not a physical column")

  private def triples(op: PhysicalOp): Boolean = op.kind match
    case PhysicalOp.Kind.Triples => true
    case _ => false

  /**
   * `(Int32, Int64)` for an int-to-long `mapValues`. Null policy comes from the child. This is not
   * [[AssumedIntLong]]: that value is [[Output.Columns]] of the same two types, and a parent that
   * compared them would treat this map as a triple project.
   */
  private def intLongPairs(child: PhysicalOp): Output = known(child) match
    case Output.Columns(Vector(key, value)) =>
      Output.IntLongPairs(
        Vector(
          ColumnLayout(ColumnType.Int32, key.nullPolicy),
          ColumnLayout(ColumnType.Int64, value.nullPolicy),
        ),
      )
    case Output.Columns(_) | Output.Opaque(_) | Output.IntLongPairs(_) =>
      Output.Opaque("int-long map value child is not a pair")

  /** Key becomes [[ColumnType.Int32]]. The value column is the child's. */
  private def mapKey(child: PhysicalOp): Output = known(child) match
    case Output.Columns(Vector(key, value, _*)) =>
      Output.Columns(Vector(ColumnLayout(ColumnType.Int32, key.nullPolicy), value))
    case Output.Opaque(reason) =>
      Output.Opaque(reason)
    case Output.IntLongPairs(_) =>
      Output.Opaque("map key does not read an int-long map value")
    case Output.Columns(_) =>
      Output.Opaque("map key child has fewer than 2 columns")

  /** Three columns. `side` marks the value that a missing partner leaves absent. */
  private def join(kind: PhysicalOp.Kind, side: MissingSide): Output = columns(kind) match
    case Output.Columns(Vector(key, left, right)) =>
      Output.Columns(mark(key, left, right, side))
    case other =>
      throw new IllegalStateException(s"join kind $kind reported $other")

  private def mark(
      key: ColumnLayout,
      left: ColumnLayout,
      right: ColumnLayout,
      side: MissingSide,
  ): Vector[ColumnLayout] = side match
    case MissingSide.Inner => Vector(key, left, right)
    case MissingSide.Left => Vector(key, left, absent(right))
    case MissingSide.Right => Vector(key, absent(left), right)
    case MissingSide.Full => Vector(key, absent(left), absent(right))

  private def absent(column: ColumnLayout): ColumnLayout =
    column.copy(nullPolicy = NullPolicy.Absence)

  /** Which hash-aggregate kernel runs. */
  enum Arm:
    case IntLongReduce
    case IntHashAggregate

  /** Int, long, or string pair columns. Absent when [[KindTable.known]] is not one of those. */
  enum PairArm:
    case IntPairs
    case LongPairs
    case StringPairs

  /** `countByKey` under an exchange. [[CountArm.IntLong]] is not a pair arm. */
  enum CountArm:
    case IntLong
    case IntPairs
    case LongPairs
    case StringPairs

  /** `distinct` of one column. A pair or a bool is not an arm. */
  enum DistinctArm:
    case Ints
    case Longs
    case Doubles
    case Strings
    case Float32s

  /**
   * `mapValues`. A layout that is not a long pair or a string pair stays on the int kernel, which
   * is the arm a non-pair child already took.
   */
  enum MapValueArm:
    case IntValues
    case LongValues
    case StringValues

  /**
   * Arm for `reduceByKey` of `child`.
   *
   * `child` is the lowered child under the exchange, not the [[PhysicalOp.HashAggregate]] node.
   */
  def reduceArm(child: PhysicalOp, reducer: Any): Arm =
    PlanAggregate.choiceFor(
      child,
      Operator.ReduceByKey,
      PlanAggregate.witnessOf(reducer),
    ) match
      case Some(KernelChoice.IntLongProjectSum) => Arm.IntLongReduce
      case Some(KernelChoice.IntHashAggregate) => Arm.IntHashAggregate
      case Some(tag) =>
        throw new IllegalStateException(s"hash aggregate bound $tag")
      case None => Arm.IntHashAggregate

  /**
   * True when collect should decode this root as an int-long sum.
   *
   * A non-reduce root, and a hash aggregate the binder did not tag
   * [[KernelChoice.IntLongProjectSum]], are false. [[PhysicalOp.JoinProbeSum]] is false.
   */
  def decodesAsIntLongSum(op: PhysicalOp): Boolean = op match
    case PhysicalOp.Agg(
          PhysicalOp.Exchange(child),
          AggForm.HashAggregate(_),
          AggKind.ReduceByKey(fn),
        ) =>
      reduceArm(child, fn) == Arm.IntLongReduce
    case _ => false

  /**
   * Pair family of `child`, or [[scala.None]] when the columns are not an int, long, or string
   * pair.
   *
   * Grouped values are [[KindTable.Grouped]] and are [[scala.None]]. [[KindTable.AssumedIntLong]]
   * and [[KindTable.ProbeSum]] are [[scala.None]]. Null policy is not part of the family.
   */
  def pairArm(child: PhysicalOp): Option[PairArm] =
    known(child) match
      case Output.Columns(columns) =>
        columns match
          case Vector(key, value) => pairTypes(key.columnType, value.columnType)
          case _ => None
      case Output.IntLongPairs(_) | Output.Opaque(_) => None

  /** Pair family, or a failure that names `what`. A grouped child fails here. */
  def requirePair(child: PhysicalOp, what: String): PairArm =
    pairArm(child).getOrElse(
      throw new IllegalStateException(
        s"$what column is ${known(child)}, expected int, long, or string pairs",
      ),
    )

  /**
   * Count arm for the child under `CountByKey(Exchange(_))`.
   *
   * [[KindTable.isIntLong]] runs first. The three pair families are [[pairArm]]. A child that is
   * neither fails the action.
   */
  def countArm(child: PhysicalOp): CountArm =
    if (isIntLong(child.schema)) CountArm.IntLong
    else
      requirePair(child, "countByKey") match
        case PairArm.IntPairs => CountArm.IntPairs
        case PairArm.LongPairs => CountArm.LongPairs
        case PairArm.StringPairs => CountArm.StringPairs

  /** Int, long, double, or string column. Any other layout fails the action. */
  def distinctArm(child: PhysicalOp): DistinctArm =
    val output = known(child)
    output match
      case Output.Columns(Vector(ColumnLayout(ColumnType.Int32, _))) => DistinctArm.Ints
      case Output.Columns(Vector(ColumnLayout(ColumnType.Int64, _))) => DistinctArm.Longs
      case Output.Columns(Vector(ColumnLayout(ColumnType.Float64, _))) => DistinctArm.Doubles
      case Output.Columns(Vector(ColumnLayout(ColumnType.Float32, _))) => DistinctArm.Float32s
      case Output.Columns(Vector(ColumnLayout(ColumnType.Utf8Dict, _))) => DistinctArm.Strings
      case Output.Columns(_) | Output.IntLongPairs(_) | Output.Opaque(_) =>
        throw new IllegalStateException(
          s"distinct column is $output, expected int, long, double, float, or string",
        )

  /** Long pairs and string pairs select their kernels. Every other layout stays on ints. */
  def mapValueArm(child: PhysicalOp): MapValueArm =
    pairArm(child) match
      case Some(PairArm.LongPairs) => MapValueArm.LongValues
      case Some(PairArm.StringPairs) => MapValueArm.StringValues
      case Some(PairArm.IntPairs) | None => MapValueArm.IntValues

  /** String-pair columns. A filter of that layout is not [[FilterChain]]. */
  def stringPairs(child: PhysicalOp): Boolean =
    pairArm(child) match
      case Some(PairArm.StringPairs) => true
      case Some(PairArm.IntPairs) | Some(PairArm.LongPairs) | None => false

  private def pairTypes(key: ColumnType, value: ColumnType): Option[PairArm] =
    (key, value) match
      case (ColumnType.Int32, ColumnType.Int32) => Some(PairArm.IntPairs)
      case (ColumnType.Int64, ColumnType.Int64) => Some(PairArm.LongPairs)
      case (ColumnType.Utf8Dict, ColumnType.Int32) => Some(PairArm.StringPairs)
      case (ColumnType.Float32, _) | (_, ColumnType.Float32) => None
      case (ColumnType.Int32, ColumnType.Int64) | (ColumnType.Int32, ColumnType.Float64) |
          (ColumnType.Int32, ColumnType.Bool) | (ColumnType.Int32, ColumnType.Utf8Dict) |
          (ColumnType.Int64, ColumnType.Int32) | (ColumnType.Int64, ColumnType.Float64) |
          (ColumnType.Int64, ColumnType.Bool) | (ColumnType.Int64, ColumnType.Utf8Dict) |
          (ColumnType.Float64, _) | (ColumnType.Bool, _) |
          (ColumnType.Utf8Dict, ColumnType.Int64) | (ColumnType.Utf8Dict, ColumnType.Float64) |
          (ColumnType.Utf8Dict, ColumnType.Bool) | (ColumnType.Utf8Dict, ColumnType.Utf8Dict) =>
        None

  /** The side whose value a missing outer-join partner leaves absent. */
  private enum MissingSide:
    case Inner, Left, Right, Full
