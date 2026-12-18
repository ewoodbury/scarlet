package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.*
import com.ewoodbury.scarlet.core.AggKind
import com.ewoodbury.scarlet.execution.schema.KernelChoice

import Executor.Columns

/**
 * Aggregate run arms of [[Executor]]: [[run]] picks the kernel each lowered [[PhysicalOp.Agg]]
 * runs; the group and keys-of-group arms follow. The keyed `reduceByKey` arms live in
 * [[RunKeyedReduce]].
 */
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
      KindTable.reduceArm(child, reduceFunc) match
        case KindTable.Arm.IntLongReduce =>
          IntLongReduce.columns(
            child,
            reduceFunc,
            selectedPartition,
            preserveAbsence,
            ordinals,
          )
        case KindTable.Arm.IntHashAggregate =>
          RunKeyedReduce.intByKey(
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
      RunKeyedReduce.longByKey(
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
      RunKeyedReduce.stringByKey(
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
          RunAggregate.groupColumns(child, selectedPartition, preserveAbsence, ordinals)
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
      KindTable.countArm(child) match
        case KindTable.CountArm.IntLong =>
          IntLongCount.columns(
            child,
            selectedPartition,
            preserveAbsence,
            ordinals,
          )
        case KindTable.CountArm.IntPairs | KindTable.CountArm.LongPairs |
            KindTable.CountArm.StringPairs =>
          RunCount.columns(child, selectedPartition, preserveAbsence, ordinals)
    case op if CountSumColumns.accepts(op) =>
      CountSumColumns.dispatch(op, selectedPartition, preserveAbsence, ordinals)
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

  /**
   * Int, long, and string `groupByKey`.
   *
   * A key, value, or row filter on an int pair, a long pair, or a string pair scatters survivor
   * ids, including a stack of one. Long-pair `groupByKey` does not read that index, so a whole-row
   * filter and a key or value filter both still reach the dense exchange. A null value on a
   * present key stays in the group. Spill still refuses that null before a file is opened. The
   * `None` path is the only one that interprets a child that did not publish a
   * [[com.ewoodbury.scarlet.columnar.Selected]].
   */

  def groupColumns(
      child: PhysicalOp,
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Columns =
    val width = PhysicalPlanner.shuffleWidth
    val workers = PhysicalPlanner.parallelism
    KindTable.requirePair(child, "groupByKey") match
      case KindTable.PairArm.IntPairs =>
        FilterChain.selected(
          child,
          selectedPartition,
          preserveAbsence,
          ordinals,
        ) match
          case Some(parts) =>
            Columns.GroupedInts(GroupByKey.int32Selected(parts, width, workers))
          case None =>
            val pairs = RunNarrow.pairsOf(
              RunColumns.interpretAt(
                child,
                selectedPartition,
                preserveAbsence,
                ordinals,
              ),
            )
            Columns.GroupedInts(GroupByKey.int32(pairs, width, workers))
      case KindTable.PairArm.StringPairs =>
        FilterChain.selected(
          child,
          selectedPartition,
          preserveAbsence,
          ordinals,
        ) match
          case Some(parts) =>
            Columns.GroupedStrings(GroupByKey.stringsSelected(parts, width, workers))
          case None =>
            val input = RunColumns.interpretAt(
              child,
              selectedPartition,
              preserveAbsence,
              ordinals,
            )
            val batches = StringPairWalk.batches(input)
            Columns.GroupedStrings(GroupByKey.strings(batches, width, workers))
      case KindTable.PairArm.LongPairs =>
        val input = RunColumns.interpretAt(
          child,
          selectedPartition,
          preserveAbsence,
          ordinals,
        )
        Columns.GroupedLongs(
          GroupByKey.int64(RunNarrow.longPairsOf(input), width, workers),
        )

  /**
   * Int, long, and string `keys` of `groupByKey`.
   *
   * A key, value, or row filter scatters survivor ids, including a stack of one, and only the key
   * column is kept. The dense path reads the key column of the child. Neither path calls
   * [[com.ewoodbury.scarlet.columnar.GroupByKey]] or [[RunCount]], so no value list is built.
   */

  def groupKeyColumns(
      child: PhysicalOp,
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Columns =
    val width = PhysicalPlanner.shuffleWidth
    val workers = PhysicalPlanner.parallelism
    FilterChain.selected(
      child,
      selectedPartition,
      preserveAbsence,
      ordinals,
    ) match
      case Some(parts) => selectedColumns(child, parts, width, workers)
      case None =>
        denseColumns(child, selectedPartition, preserveAbsence, ordinals, width, workers)

  private def selectedColumns(
      child: PhysicalOp,
      parts: Vector[Selected],
      width: Int,
      workers: Int,
  ): Columns = arm(child) match
    case KindTable.PairArm.IntPairs =>
      Columns.Ints(GroupByKeyKeys.int32Selected(parts, width, workers))
    case KindTable.PairArm.LongPairs =>
      Columns.Longs(GroupByKeyKeys.int64Selected(parts, width, workers))
    case KindTable.PairArm.StringPairs =>
      Columns.Strings(GroupByKeyKeys.stringsSelected(parts, width, workers))

  private def denseColumns(
      child: PhysicalOp,
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
      width: Int,
      workers: Int,
  ): Columns =
    val input = RunColumns.interpretAt(
      child,
      selectedPartition,
      preserveAbsence,
      ordinals,
    )
    arm(child) match
      case KindTable.PairArm.IntPairs =>
        Columns.Ints(
          GroupByKeyKeys.int32(RunNarrow.pairsOf(input), width, workers),
        )
      case KindTable.PairArm.LongPairs =>
        Columns.Longs(
          GroupByKeyKeys.int64(RunNarrow.longPairsOf(input), width, workers),
        )
      case KindTable.PairArm.StringPairs =>
        Columns.Strings(
          GroupByKeyKeys.strings(StringPairWalk.batches(input), width, workers),
        )

  /** Pair family. A layout that is not an int, long, or string pair fails the action. */
  private def arm(child: PhysicalOp): KindTable.PairArm =
    KindTable
      .pairArm(child)
      .getOrElse(
        throw new IllegalArgumentException(
          s"groupByKey keys expects int, long, or string pairs, found ${child.shape}",
        ),
      )
