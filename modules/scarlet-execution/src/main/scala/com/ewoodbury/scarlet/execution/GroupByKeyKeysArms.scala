package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.{GroupByKeyKeys, Selected}

import ColumnarInterpreter.Columns

/**
 * Int, long, and string `keys` of `groupByKey`.
 *
 * A key, value, or row filter scatters survivor ids, including a stack of one, and only the key
 * column is kept. The dense path reads the key column of the child. Neither path calls
 * [[com.ewoodbury.scarlet.columnar.GroupByKey]] or [[CountByKeyArms]], so no value list is built.
 */
private[execution] object GroupByKeyKeysArms:

  def columns(
      child: PhysicalOp,
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Columns =
    val width = ColumnarPlanner.shuffleWidth
    val workers = ColumnarPlanner.parallelism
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
    case ExecutionRoute.PairArm.IntPairs =>
      Columns.Ints(GroupByKeyKeys.int32Selected(parts, width, workers))
    case ExecutionRoute.PairArm.LongPairs =>
      Columns.Longs(GroupByKeyKeys.int64Selected(parts, width, workers))
    case ExecutionRoute.PairArm.StringPairs =>
      Columns.Strings(GroupByKeyKeys.stringsSelected(parts, width, workers))

  private def denseColumns(
      child: PhysicalOp,
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
      width: Int,
      workers: Int,
  ): Columns =
    val input = ColumnarInterpreter.interpretAt(
      child,
      selectedPartition,
      preserveAbsence,
      ordinals,
    )
    arm(child) match
      case ExecutionRoute.PairArm.IntPairs =>
        Columns.Ints(
          GroupByKeyKeys.int32(ColumnarInterpreter.pairsOf(input), width, workers),
        )
      case ExecutionRoute.PairArm.LongPairs =>
        Columns.Longs(
          GroupByKeyKeys.int64(ColumnarInterpreter.longPairsOf(input), width, workers),
        )
      case ExecutionRoute.PairArm.StringPairs =>
        Columns.Strings(
          GroupByKeyKeys.strings(StringPairWalk.batches(input), width, workers),
        )

  /** Pair family. A layout that is not an int, long, or string pair fails the action. */
  private def arm(child: PhysicalOp): ExecutionRoute.PairArm =
    ExecutionRoute
      .pairArm(child)
      .getOrElse(
        throw new IllegalArgumentException(
          s"groupByKey keys expects int, long, or string pairs, found ${child.shape}",
        ),
      )
