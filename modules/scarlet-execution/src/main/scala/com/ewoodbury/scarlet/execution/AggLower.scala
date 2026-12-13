package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.AggKind
import com.ewoodbury.scarlet.execution.schema.ColumnBinding.{Operator, ReducerWitness}
import com.ewoodbury.scarlet.execution.schema.{ColumnBinding, KernelChoice, Layout}

/**
 * Builds [[PhysicalOp.Agg]] for the typed aggregates.
 *
 * Each method is the policy that used to live in its own lowering. The child is an exchange, and
 * the kernel performs the shuffle. A layout the binder does not tag stays on the row path.
 */
private[execution] object AggLower:

  /**
   * Int, long, and string `countByKey`, and `countByKey` of a triple project.
   *
   * A null key is dropped. The value column is not read, so a null value still counts. A triple
   * project reports `[Int32, Int64]` and is also a count. The exchange wraps that project. An int
   * inner sort-merge or broadcast under that project is rewritten to a hash join of two exchanges.
   * One filter of the triple row, the triple key, or either triple value, between the project and
   * that join, stays in place. One key or value filter immediately above the project is kept. A
   * second filter stays on the row path. An int inner hash, broadcast, or sort-merge join is
   * [[JoinAggregateBinding]]: a count of a hash join, with no extra exchange and no inserted
   * project. [[Layout.AssumedIntLong]] is not the pair arm.
   */
  def count(child: PhysicalOp): Option[PhysicalOp] =
    countHashProject(child) match
      case Some(projected) => Some(countNode(projected))
      case None if countIntLongProject(child) => Some(countNode(child))
      case None if countIntLongValue(child) => Some(countNode(child))
      case None => JoinAggregateBinding.count(child).orElse(countFromTag(child))

  /**
   * `reduceByKey` for the pair layouts the columnar kernels accept.
   *
   * The binder tag picks the form. A triple project reports `[Int32, Int64]` and is a hash
   * aggregate tagged [[PhysicalOp.HashAggregateTag.IntLongSum]]. Addition of an int-to-long map
   * stays that sum. Any other `(Long, Long) => Long` is [[AggForm.IntLongHashAggregate]].
   */
  def reduce(child: PhysicalOp, reducer: ReducerWitness, fn: AnyRef): Option[PhysicalOp] =
    val kind = AggKind.ReduceByKey(fn)
    reduceHashProject(child) match
      case Some(projected) => Some(reduceSum(projected, kind))
      case None if reduceIntLongProject(child) => Some(reduceSum(child, kind))
      case None if reduceIntLongMap(child) => reduceIntLong(child, reducer, kind)
      case None => reduceFromTag(child, kind)

  /**
   * Int, long, and string `groupByKey`, plus an int-to-long `mapValues`.
   *
   * A filter of that map does not lower. [[PhysicalOp.Kind.Pairs]], [[PhysicalOp.Kind.LongPairs]],
   * and [[PhysicalOp.Kind.StringPairs]] do, when the binder tags [[KernelChoice.GroupByKey]].
   */
  def group(child: PhysicalOp): Option[PhysicalOp] =
    if groupIntLongValue(child) then Some(groupNode(child))
    else if groupTagged(child) && PairKinds.accepts(child.kind) then Some(groupNode(child))
    else
      LoweringTrace.note("GroupByKeyOp", child.kind, "GroupByKeyLowering")
      None

  /**
   * `countSumByKey`, `countSumByLongKey`, `countSumByStringKey`, and `countSumByIntLongKey`.
   *
   * [[KernelChoice.CountSum]] picks the form from the child kind. A widened `(Int, Long)` map,
   * including one filter or one `Long => Long` map above it, is [[AggForm.IntLongCountSum]].
   */
  def countSum(child: PhysicalOp): Option[PhysicalOp] =
    if IntLongParents.widened(child) then Some(countSumNode(child, AggForm.IntLongCountSum))
    else countSumFromKind(child)

  /** `(Int, Int)` `minByKey` and `maxByKey`. `minimum` selects the min. */
  def extremum(child: PhysicalOp, minimum: Boolean): Option[PhysicalOp] =
    (ColumnBinding.asked(child, Operator.ExtremumByKey), child.kind) match
      case (Some(KernelChoice.IntExtremum), PhysicalOp.Kind.Pairs) =>
        val form = AggForm.IntExtremum(minimum)
        Some(PhysicalOp.Agg(PhysicalOp.Exchange(child), form, AggKind.Extremum(minimum)))
      case _ =>
        LoweringTrace.note("ExtremumByKeyOp", child.kind, "ExtremumLowering")
        None

  private def countFromTag(child: PhysicalOp): Option[PhysicalOp] =
    if countAssumedIntLong(child) then
      LoweringTrace.note("CountByKeyOp", child.kind, "CountByKeyLowering")
      None
    else
      ColumnBinding.asked(child, Operator.CountByKey) match
        case Some(KernelChoice.CountByKey) => Some(countNode(child))
        case _ =>
          LoweringTrace.note("CountByKeyOp", child.kind, "CountByKeyLowering")
          None

  @SuppressWarnings(Array("org.wartremover.warts.Equals"))
  private def countAssumedIntLong(child: PhysicalOp): Boolean =
    Layout.known(child) == Layout.AssumedIntLong

  private def countNode(child: PhysicalOp): PhysicalOp =
    PhysicalOp.Agg(PhysicalOp.Exchange(child), AggForm.CountByKey, AggKind.CountByKey)

  private def countHashProject(child: PhysicalOp): Option[PhysicalOp] = child match
    case PhysicalOp.Project(under, fn) =>
      HintedJoin.hashedUnder(under).map(joined => PhysicalOp.Project(joined, fn))
    case PhysicalOp.Filter(PhysicalOp.Project(under, fn), slot, predicate)
        if countKeyOrValue(slot) =>
      HintedJoin.hashedInner(under).map { joined =>
        PhysicalOp.Filter(PhysicalOp.Project(joined, fn), slot, predicate)
      }
    case _ => None

  private def countIntLongProject(child: PhysicalOp): Boolean = child match
    case PhysicalOp.Project(under, _) if HintedJoin.hintedJoin(under) => false
    case PhysicalOp.Filter(PhysicalOp.Project(under, _), slot, _)
        if countKeyOrValue(slot) && !HintedJoin.hintedJoin(under) =>
      true
    case PhysicalOp.Filter(_, _, _) => false
    case _ =>
      child.kind match
        case PhysicalOp.Kind.Triples => PhysicalSchema.isIntLong(child.schema)
        case _ => false

  private def countIntLongValue(child: PhysicalOp): Boolean = child match
    case _: PhysicalOp.IntLongMapValue => true
    case _ => false

  private def countKeyOrValue(slot: PhysicalOp.Slot): Boolean = slot match
    case PhysicalOp.Slot.Key | PhysicalOp.Slot.Value => true
    case _ => false

  private def reduceIntLong(
      child: PhysicalOp,
      reducer: ReducerWitness,
      kind: AggKind,
  ): Option[PhysicalOp] =
    reducer match
      case ReducerWitness.AddsLongs => Some(reduceSum(child, kind))
      case ReducerWitness.Other =>
        Some(PhysicalOp.Agg(PhysicalOp.Exchange(child), AggForm.IntLongHashAggregate, kind))
      case ReducerWitness.NotApplicable | ReducerWitness.NotLongs => None

  private def reduceFromTag(child: PhysicalOp, kind: AggKind): Option[PhysicalOp] =
    val form = ColumnBinding.asked(child, Operator.ReduceByKey) match
      case Some(KernelChoice.IntHashAggregate) =>
        Some(AggForm.HashAggregate(PhysicalOp.HashAggregateTag.IntHash))
      case Some(KernelChoice.LongHashAggregate) => Some(AggForm.LongHashAggregate)
      case Some(KernelChoice.StringHashAggregate) => Some(AggForm.StringHashAggregate)
      case _ =>
        LoweringTrace.note("ReduceByKeyOp", child.kind, "ReduceByKeyLowering")
        None
    form.map(PhysicalOp.Agg(PhysicalOp.Exchange(child), _, kind))

  private def reduceSum(child: PhysicalOp, kind: AggKind): PhysicalOp =
    PhysicalOp.Agg(
      PhysicalOp.Exchange(child),
      AggForm.HashAggregate(PhysicalOp.HashAggregateTag.IntLongSum),
      kind,
    )

  private def reduceHashProject(child: PhysicalOp): Option[PhysicalOp] = child match
    case PhysicalOp.Project(under, fn) =>
      HintedJoin.hashedUnder(under).map(joined => PhysicalOp.Project(joined, fn))
    case _ => None

  private def reduceIntLongMap(child: PhysicalOp): Boolean = child match
    case _: PhysicalOp.IntLongMapValue => true
    case _ => false

  private def reduceIntLongProject(child: PhysicalOp): Boolean = child match
    case PhysicalOp.Filter(_, _, _) => false
    case PhysicalOp.Project(under, _) if HintedJoin.hintedJoin(under) => false
    case _ =>
      child.kind match
        case PhysicalOp.Kind.Triples => PhysicalSchema.isIntLong(child.schema)
        case _ => false

  private def groupNode(child: PhysicalOp): PhysicalOp =
    PhysicalOp.Agg(PhysicalOp.Exchange(child), AggForm.GroupByKey, AggKind.GroupByKey)

  private def groupIntLongValue(child: PhysicalOp): Boolean = child match
    case _: PhysicalOp.IntLongMapValue => true
    case _ => false

  private def groupTagged(child: PhysicalOp): Boolean =
    ColumnBinding.asked(child, Operator.GroupByKey) match
      case Some(KernelChoice.GroupByKey) => true
      case _ => false

  private def countSumNode(child: PhysicalOp, form: AggForm): PhysicalOp =
    val kind = form match
      case AggForm.LongCountSum => AggKind.CountSumLong
      case AggForm.StringCountSum => AggKind.CountSumString
      case AggForm.IntLongCountSum => AggKind.CountSumIntLong
      case _ => AggKind.CountSumInt
    PhysicalOp.Agg(PhysicalOp.Exchange(child), form, kind)

  private def countSumFromKind(child: PhysicalOp): Option[PhysicalOp] =
    ColumnBinding.asked(child, Operator.CountSumByKey) match
      case Some(KernelChoice.CountSum) =>
        child.kind match
          case PhysicalOp.Kind.Pairs => Some(countSumNode(child, AggForm.CountSum))
          case PhysicalOp.Kind.LongPairs => Some(countSumNode(child, AggForm.LongCountSum))
          case PhysicalOp.Kind.StringPairs => Some(countSumNode(child, AggForm.StringCountSum))
          case _ =>
            LoweringTrace.note("CountSumByKeyOp", child.kind, "CountSumLowering")
            None
      case _ =>
        LoweringTrace.note("CountSumByKeyOp", child.kind, "CountSumLowering")
        None
