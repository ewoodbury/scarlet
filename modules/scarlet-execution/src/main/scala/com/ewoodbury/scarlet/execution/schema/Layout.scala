package com.ewoodbury.scarlet.execution.schema

import com.ewoodbury.scarlet.columnar.LogicalType
import com.ewoodbury.scarlet.execution.{
  AggForm,
  SortForm,
  JoinClass,
  JoinNode,
  PhysicalOp,
  PhysicalSchema,
}

/**
 * Output columns of a [[PhysicalOp]], beside [[PhysicalOp.schema]].
 *
 * This is not [[com.ewoodbury.scarlet.execution.Layout]], the batch enum. `schema` stays the
 * admission schema. [[com.ewoodbury.scarlet.execution.ExecutionRoute]] chooses
 * [[KernelChoice.IntLongProjectSum]] from the binder.
 * [[com.ewoodbury.scarlet.execution.schema.Describe]] reads the tag stored on the hash aggregate.
 * [[PhysicalSchema.isIntLongAggregate]] is the schema fact and is not that label. The planner does
 * not read this report. [[known]] reads the case class. A filter and an exchange copy the child. A
 * pipeline, a union, and a dedupe report [[PhysicalOp.kind]]. A join's three columns are the
 * columns of its kind. An outer join marks the missing value [[NullPolicy.Absence]]. A triple
 * [[PhysicalOp.Project]] is [[Layout.AssumedIntLong]]. [[PhysicalOp.GroupByKey]] and
 * [[PhysicalOp.GroupedDecode]] are [[Layout.Grouped]]. [[PhysicalOp.JoinProbeSum]] is
 * [[Layout.ProbeSum]]. [[PhysicalOp.MapKey]] rewrites the key to [[ColumnType.Int32]] and copies
 * the value. [[PhysicalOp.MapValue]] reports the kind it already copies.
 */
private[execution] object Layout:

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

  /** What `op` already determines. Does not call [[ColumnarPlanner.lower]]. */
  def known(op: PhysicalOp): Output = op match
    case PhysicalOp.Scan(PhysicalOp.Kind.Columns, _) =>
      Output.Opaque("wide row")
    case PhysicalOp.Scan(kind, _) =>
      columns(kind)
    case PhysicalOp.Filter(child, _) =>
      known(child)
    case PhysicalOp.Exchange(child) =>
      known(child)
    case PhysicalOp.Project(child) if triples(child) =>
      AssumedIntLong
    case PhysicalOp.Project(child) =>
      known(child)
    case PhysicalOp.MapKey(child) =>
      mapKey(child)
    case PhysicalOp.Agg(_, AggForm.GroupedDecode) =>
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
    case PhysicalOp.IntLongMapValue(child) =>
      intLongPairs(child)
    case PhysicalOp.Agg(_, AggForm.GroupByKey) =>
      Grouped
    case node @ PhysicalOp.Agg(_, AggForm.CountByKey) =>
      columns(node.kind)
    case node @ PhysicalOp.Agg(_, AggForm.CountSum) =>
      columns(node.kind)
    case node @ PhysicalOp.Agg(_, AggForm.LongCountSum) =>
      columns(node.kind)
    case node @ PhysicalOp.Agg(_, AggForm.StringCountSum) =>
      columns(node.kind)
    case node @ PhysicalOp.Agg(_, AggForm.IntLongCountSum) =>
      columns(node.kind)
    case PhysicalOp.Agg(_, AggForm.IntLongHashAggregate) |
        PhysicalOp.Sort(_, SortForm.SortByIntLongKey) |
        PhysicalOp.Sort(_, SortForm.SortByIntLongValueDesc) =>
      Output.IntLongPairs(
        Vector(
          ColumnLayout(ColumnType.Int32, NullPolicy.Nullable),
          ColumnLayout(ColumnType.Int64, NullPolicy.Nullable),
        ),
      )
    case node @ PhysicalOp.Agg(_, AggForm.HashAggregate(_)) =>
      columns(node.kind)
    case node @ PhysicalOp.Agg(_, AggForm.LongHashAggregate) =>
      columns(node.kind)
    case node @ PhysicalOp.Agg(_, AggForm.StringHashAggregate) =>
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
        case JoinClass.Place.Inner => OuterSide.Inner
        case JoinClass.Place.Left => OuterSide.Left
        case JoinClass.Place.Right => OuterSide.Right
        case JoinClass.Place.Full => OuterSide.Full
      join(node.kind, side)
    case node @ PhysicalOp.Agg(_, AggForm.IntExtremum(_)) =>
      columns(node.kind)
    case _: PhysicalOp.WideFilter | _: PhysicalOp.WideProject | _: PhysicalOp.WideHashJoin |
        _: PhysicalOp.WideBroadcastJoin | _: PhysicalOp.WideHashLeftJoin |
        _: PhysicalOp.WideBroadcastLeftJoin | _: PhysicalOp.WideGroup |
        _: PhysicalOp.WideGroupList | _: PhysicalOp.WideSort | _: PhysicalOp.WideLimit |
        _: PhysicalOp.WideDistinct | _: PhysicalOp.WideIntersect | _: PhysicalOp.WideExcept |
        _: PhysicalOp.WideWindow =>
      Output.Opaque("wide row")

  private def columns(kind: PhysicalOp.Kind): Output =
    Output.Columns(
      PhysicalSchema
        .ofKind(kind)
        .map { tpe =>
          ColumnLayout(columnType(tpe), NullPolicy.Nullable)
        }
        .toVector,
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
  private def join(kind: PhysicalOp.Kind, side: OuterSide): Output = columns(kind) match
    case Output.Columns(Vector(key, left, right)) =>
      Output.Columns(mark(key, left, right, side))
    case other =>
      throw new IllegalStateException(s"join kind $kind reported $other")

  private def mark(
      key: ColumnLayout,
      left: ColumnLayout,
      right: ColumnLayout,
      side: OuterSide,
  ): Vector[ColumnLayout] = side match
    case OuterSide.Inner => Vector(key, left, right)
    case OuterSide.Left => Vector(key, left, absent(right))
    case OuterSide.Right => Vector(key, absent(left), right)
    case OuterSide.Full => Vector(key, absent(left), absent(right))

  private def absent(column: ColumnLayout): ColumnLayout =
    column.copy(nullPolicy = NullPolicy.Absence)

private[execution] enum ColumnType:
  case Int32, Int64, Float64, Bool, Utf8Dict, Float32

/**
 * `Absence` is a missing outer-join partner. It is not [[NullPolicy.Nullable]].
 */
private[execution] enum NullPolicy:
  case Present, Nullable, Absence

private[execution] final case class ColumnLayout(columnType: ColumnType, nullPolicy: NullPolicy)

private[execution] enum Output:
  case Columns(columns: Vector[ColumnLayout])

  /**
   * `(Int32, Int64)` written by an int-to-long `mapValues`. Both columns keep the child's null
   * policy. This is not [[Layout.AssumedIntLong]] and not [[Layout.ProbeSum]].
   */
  case IntLongPairs(columns: Vector[ColumnLayout])
  case Opaque(reason: String)

private enum OuterSide:
  case Inner, Left, Right, Full
