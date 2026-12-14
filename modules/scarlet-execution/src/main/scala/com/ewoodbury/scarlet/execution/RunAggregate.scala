package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.AggKind
import com.ewoodbury.scarlet.execution.schema.KernelChoice

import Executor.Columns

/** Aggregate run arms of [[Executor]]: the kernel each lowered [[PhysicalOp.Agg]] runs. */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Any",
    "org.wartremover.warts.AsInstanceOf",
    "org.wartremover.warts.Throw",
  ),
)
private[execution] object RunAggregate:

  def run(
      op: PhysicalOp,
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Columns = op match
    case PhysicalOp.Agg(
          PhysicalOp.Exchange(child),
          AggForm.HashAggregate(_),
          AggKind.ReduceByKey(fn),
        ) =>
      val reduceFunc = fn.asInstanceOf[(Any, Any) => Any]
      ExecutionRoute.reduceArm(child, reduceFunc) match
        case ExecutionRoute.Arm.IntLongReduce =>
          IntLongReduce.columns(
            child,
            reduceFunc,
            selectedPartition,
            preserveAbsence,
            ordinals,
          )
        case ExecutionRoute.Arm.IntHashAggregate =>
          ReduceArms.intByKey(
            child,
            reduceFunc,
            selectedPartition,
            preserveAbsence,
            ordinals,
          )
    case PhysicalOp.Agg(
          PhysicalOp.Exchange(child),
          AggForm.LongHashAggregate,
          AggKind.ReduceByKey(fn),
        ) =>
      val reduceFunc = fn.asInstanceOf[(Any, Any) => Any]
      ReduceArms.longByKey(
        child,
        reduceFunc,
        selectedPartition,
        preserveAbsence,
        ordinals,
      )
    case PhysicalOp.Agg(
          PhysicalOp.Exchange(child),
          AggForm.StringHashAggregate,
          AggKind.ReduceByKey(fn),
        ) =>
      val reduceFunc = fn.asInstanceOf[(Any, Any) => Any]
      ReduceArms.stringByKey(
        child,
        reduceFunc,
        selectedPartition,
        preserveAbsence,
        ordinals,
      )
    case PhysicalOp.Agg(PhysicalOp.Exchange(child), AggForm.GroupByKey, AggKind.GroupByKey) =>
      // Boundary guard: take refuses a group, so a selector never reaches this arm.
      require(selectedPartition.isEmpty, "a partition selector cannot run an aggregate")
      child match
        case _: PhysicalOp.IntLongMapValue =>
          IntLongGroup.columns(child, preserveAbsence, ordinals)
        case _ =>
          GroupByArms.columns(child, selectedPartition, preserveAbsence, ordinals)
    case PhysicalOp.Agg(
          PhysicalOp.TypedJoin(
            PhysicalOp.Exchange(leftOp),
            PhysicalOp.Exchange(rightOp),
            KernelChoice.HashJoin,
            _,
            _,
          ),
          AggForm.CountByKey,
          AggKind.CountByKey,
        ) =>
      // Every hint that lowers to a hash join of two exchanges runs here.
      // The sides are already exchanged. There is no user project, so the count is the join key.
      require(selectedPartition.isEmpty, "a partition selector cannot run an aggregate")
      JoinCountByKey.columns(leftOp, rightOp, preserveAbsence, ordinals)
    case PhysicalOp.Agg(PhysicalOp.Exchange(child), AggForm.CountByKey, AggKind.CountByKey) =>
      ExecutionRoute.countArm(child) match
        case ExecutionRoute.CountArm.IntLong =>
          IntLongCount.columns(
            child,
            selectedPartition,
            preserveAbsence,
            ordinals,
          )
        case ExecutionRoute.CountArm.IntPairs | ExecutionRoute.CountArm.LongPairs |
            ExecutionRoute.CountArm.StringPairs =>
          CountByKeyArms.columns(child, selectedPartition, preserveAbsence, ordinals)
    case op if CountSumColumns.accepts(op) =>
      CountSumColumns.dispatch(op, selectedPartition, preserveAbsence, ordinals)
    case op if ExtremumColumns.accepts(op) =>
      ExtremumColumns.dispatch(op, selectedPartition, preserveAbsence, ordinals)
    case PhysicalOp.Agg(
          PhysicalOp.Exchange(child),
          AggForm.IntLongHashAggregate,
          AggKind.ReduceByKey(fn),
        ) =>
      val reduceFunc = fn.asInstanceOf[(Any, Any) => Any]
      IntLongBinColumns.columns(
        child,
        reduceFunc,
        selectedPartition,
        preserveAbsence,
        ordinals,
      )
    case _ =>
      throw new IllegalStateException(
        s"no interpreter arm for ${op.shape}",
      )
