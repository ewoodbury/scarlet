package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.*
import com.ewoodbury.scarlet.core.Plan

import ColumnarInterpreter.{Columns, interpretAt, longPairsOf}

/**
 * Outer joins of `(Long, Long)` and `(String, Int)` pairs.
 *
 * Each arm forces `preserveAbsence` on and does not read the flag the caller passed. A null value
 * throws [[ColumnarFallback]] before the kernel. The kind's outer decode throws on a clear
 * validity bit that is not an absence mark, so the null cannot be emitted. Hash and broadcast
 * right outer run the left-outer kernel on swapped inputs and swap the value columns back once.
 * Sort-merge right does not swap again: [[OuterPipeline.sortMergeRightOuterJoin]] already restored
 * `(key, left, right)`.
 */
private[execution] object OuterArms:

  private enum Side:
    case Left, Right, Full

  private enum Strategy:
    case Broadcast, Hash, SortMerge

  private final case class Kind(
      pipeline: OuterPipeline,
      pairsOf: Columns => Vector[ColumnBatch],
  )

  private val long = Kind(LongOuterPipeline, longPairsOf)
  private val string = Kind(StringOuterPipeline, StringPairWalk.batches)

  def run(
      family: JoinNode.Family,
      place: JoinClass.Place,
      how: JoinNode.How,
      left: Plan[_],
      right: Plan[_],
      leftOp: PhysicalOp,
      rightOp: PhysicalOp,
      selectedPartition: Option[Int],
      ordinals: Set[Int],
  ): Columns =
    val kind = family match
      case JoinNode.Family.LongPairs => long
      case JoinNode.Family.StringPairs => string
      case JoinNode.Family.IntPairs | JoinNode.Family.IntLong =>
        throw new IllegalStateException("long or string outer join expected")
    val side = place match
      case JoinClass.Place.Left => Side.Left
      case JoinClass.Place.Right => Side.Right
      case JoinClass.Place.Full => Side.Full
      case JoinClass.Place.Inner =>
        throw new IllegalStateException("outer join expected an outer place")
    val strategy = how match
      case JoinNode.How.Broadcast => Strategy.Broadcast
      case JoinNode.How.Hash => Strategy.Hash
      case JoinNode.How.SortMerge => Strategy.SortMerge
    val pipeline = kind.pipeline
    val leftBatches = pairs(kind, left, leftOp, selectedPartition, ordinals)
    val rightBatches = pairs(kind, right, rightOp, selectedPartition, ordinals)
    val present =
      pipeline.valuesFullyPresent(leftBatches) && pipeline.valuesFullyPresent(rightBatches)
    if (!present) then
      val name = side match
        case Side.Left => "left"
        case Side.Right => "right"
        case Side.Full => "full"
      throw new ColumnarFallback(s"a null value on a $name outer join stays on the row path")
    (side, strategy) match
      case (Side.Left, found) =>
        Columns.Outer(leftJoin(pipeline, found, leftBatches, rightBatches), AbsentSide.Right)
      case (Side.Right, Strategy.SortMerge) =>
        val joined = pipeline.sortMergeRightOuterJoin(
          leftBatches,
          rightBatches,
          ColumnarPlanner.shuffleWidth,
          ColumnarPlanner.parallelism,
          ColumnarPlanner.batchSize,
        )
        Columns.Outer(joined, AbsentSide.Left)
      case (Side.Right, found) =>
        // The right input is the probe. Absence moves with the left value.
        val joined = leftJoin(pipeline, found, rightBatches, leftBatches)
        Columns.Outer(ColumnBatches.swapValueColumns(joined), AbsentSide.Left)
      case (Side.Full, found) =>
        Columns.Outer(fullJoin(pipeline, found, leftBatches, rightBatches), AbsentSide.Both)

  private def pairs(
      kind: Kind,
      plan: Plan[_],
      op: PhysicalOp,
      selectedPartition: Option[Int],
      ordinals: Set[Int],
  ): Vector[ColumnBatch] =
    kind.pairsOf(interpretAt(plan, op, selectedPartition, preserveAbsence = true, ordinals))

  private def leftJoin(
      pipeline: OuterPipeline,
      strategy: Strategy,
      probe: Vector[ColumnBatch],
      build: Vector[ColumnBatch],
  ): Vector[ColumnBatch] =
    val budget = ColumnarPlanner.activeConf.broadcastBuildBudgetBytes
    strategy match
      case Strategy.Broadcast =>
        pipeline.broadcastLeftOuterJoin(probe, build, ColumnarPlanner.parallelism, budget)
      case Strategy.Hash =>
        pipeline.hashLeftOuterJoin(
          probe,
          build,
          ColumnarPlanner.shuffleWidth,
          ColumnarPlanner.parallelism,
          ColumnarPlanner.batchSize,
          budget,
        )
      case Strategy.SortMerge =>
        pipeline.sortMergeLeftOuterJoin(
          probe,
          build,
          ColumnarPlanner.shuffleWidth,
          ColumnarPlanner.parallelism,
          ColumnarPlanner.batchSize,
        )

  /** The probe is the left input, so the kernel batch is already `(key, left, right)`. */
  private def fullJoin(
      pipeline: OuterPipeline,
      strategy: Strategy,
      probe: Vector[ColumnBatch],
      build: Vector[ColumnBatch],
  ): Vector[ColumnBatch] =
    val budget = ColumnarPlanner.activeConf.broadcastBuildBudgetBytes
    strategy match
      case Strategy.Broadcast =>
        pipeline.broadcastFullOuterJoin(probe, build, ColumnarPlanner.parallelism, budget)
      case Strategy.Hash =>
        pipeline.hashFullOuterJoin(
          probe,
          build,
          ColumnarPlanner.shuffleWidth,
          ColumnarPlanner.parallelism,
          ColumnarPlanner.batchSize,
          budget,
        )
      case Strategy.SortMerge =>
        pipeline.sortMergeFullOuterJoin(
          probe,
          build,
          ColumnarPlanner.shuffleWidth,
          ColumnarPlanner.parallelism,
          ColumnarPlanner.batchSize,
        )
