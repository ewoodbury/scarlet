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

  private final case class Matched(
      kind: Kind,
      side: Side,
      strategy: Strategy,
      left: Plan[_],
      right: Plan[_],
      leftOp: PhysicalOp,
      rightOp: PhysicalOp,
  )

  def accepts(plan: Plan[_], op: PhysicalOp): Boolean = matched(plan, op).isDefined

  def run(
      plan: Plan[_],
      op: PhysicalOp,
      selectedPartition: Option[Int],
      ordinals: Set[Int],
  ): Columns =
    val m = matched(plan, op).getOrElse(
      throw new IllegalStateException(
        s"physical tree does not match ${plan.getClass.getSimpleName}",
      ),
    )
    val pipeline = m.kind.pipeline
    val leftBatches = pairs(m.kind, m.left, m.leftOp, selectedPartition, ordinals)
    val rightBatches = pairs(m.kind, m.right, m.rightOp, selectedPartition, ordinals)
    val present =
      pipeline.valuesFullyPresent(leftBatches) && pipeline.valuesFullyPresent(rightBatches)
    if (!present) then
      val name = m.side match
        case Side.Left => "left"
        case Side.Right => "right"
        case Side.Full => "full"
      throw new ColumnarFallback(s"a null value on a $name outer join stays on the row path")
    (m.side, m.strategy) match
      case (Side.Left, strategy) =>
        Columns.Outer(leftJoin(pipeline, strategy, leftBatches, rightBatches), AbsentSide.Right)
      case (Side.Right, Strategy.SortMerge) =>
        val joined = pipeline.sortMergeRightOuterJoin(
          leftBatches,
          rightBatches,
          ColumnarPlanner.shuffleWidth,
          ColumnarPlanner.parallelism,
          ColumnarPlanner.batchSize,
        )
        Columns.Outer(joined, AbsentSide.Left)
      case (Side.Right, strategy) =>
        // The right input is the probe. Absence moves with the left value.
        val joined = leftJoin(pipeline, strategy, rightBatches, leftBatches)
        Columns.Outer(ColumnBatches.swapValueColumns(joined), AbsentSide.Left)
      case (Side.Full, strategy) =>
        Columns.Outer(fullJoin(pipeline, strategy, leftBatches, rightBatches), AbsentSide.Both)

  private def matched(plan: Plan[_], op: PhysicalOp): Option[Matched] =
    for
      (kind, side, strategy, leftOp, rightOp) <- shape(op)
      (requested, left, right) <- planInputs(side, plan)
      if strategyAccepts(strategy, requested)
    yield Matched(kind, side, strategy, left, right, leftOp, rightOp)

  /** Hash and sort-merge children are exchanges; broadcast children are not. */
  private def shape(op: PhysicalOp): Option[(Kind, Side, Strategy, PhysicalOp, PhysicalOp)] =
    import PhysicalOp.Exchange
    op match
      case PhysicalOp.LongBroadcastLeftOuter(l, r) =>
        Some((long, Side.Left, Strategy.Broadcast, l, r))
      case PhysicalOp.LongHashLeftOuter(Exchange(l), Exchange(r)) =>
        Some((long, Side.Left, Strategy.Hash, l, r))
      case PhysicalOp.LongSortMergeLeftOuter(Exchange(l), Exchange(r)) =>
        Some((long, Side.Left, Strategy.SortMerge, l, r))
      case PhysicalOp.LongBroadcastRightOuter(l, r) =>
        Some((long, Side.Right, Strategy.Broadcast, l, r))
      case PhysicalOp.LongHashRightOuter(Exchange(l), Exchange(r)) =>
        Some((long, Side.Right, Strategy.Hash, l, r))
      case PhysicalOp.LongSortMergeRightOuter(Exchange(l), Exchange(r)) =>
        Some((long, Side.Right, Strategy.SortMerge, l, r))
      case PhysicalOp.LongBroadcastFullOuter(l, r) =>
        Some((long, Side.Full, Strategy.Broadcast, l, r))
      case PhysicalOp.LongHashFullOuter(Exchange(l), Exchange(r)) =>
        Some((long, Side.Full, Strategy.Hash, l, r))
      case PhysicalOp.LongSortMergeFullOuter(Exchange(l), Exchange(r)) =>
        Some((long, Side.Full, Strategy.SortMerge, l, r))
      case PhysicalOp.StringBroadcastLeftOuter(l, r) =>
        Some((string, Side.Left, Strategy.Broadcast, l, r))
      case PhysicalOp.StringHashLeftOuter(Exchange(l), Exchange(r)) =>
        Some((string, Side.Left, Strategy.Hash, l, r))
      case PhysicalOp.StringSortMergeLeftOuter(Exchange(l), Exchange(r)) =>
        Some((string, Side.Left, Strategy.SortMerge, l, r))
      case PhysicalOp.StringBroadcastRightOuter(l, r) =>
        Some((string, Side.Right, Strategy.Broadcast, l, r))
      case PhysicalOp.StringHashRightOuter(Exchange(l), Exchange(r)) =>
        Some((string, Side.Right, Strategy.Hash, l, r))
      case PhysicalOp.StringSortMergeRightOuter(Exchange(l), Exchange(r)) =>
        Some((string, Side.Right, Strategy.SortMerge, l, r))
      case PhysicalOp.StringBroadcastFullOuter(l, r) =>
        Some((string, Side.Full, Strategy.Broadcast, l, r))
      case PhysicalOp.StringHashFullOuter(Exchange(l), Exchange(r)) =>
        Some((string, Side.Full, Strategy.Hash, l, r))
      case PhysicalOp.StringSortMergeFullOuter(Exchange(l), Exchange(r)) =>
        Some((string, Side.Full, Strategy.SortMerge, l, r))
      case _ => None

  private def planInputs(
      side: Side,
      plan: Plan[_],
  ): Option[(Option[Plan.JoinStrategy], Plan[_], Plan[_])] =
    (side, plan) match
      case (Side.Left, Plan.LeftOuterJoinOp(left, right, requested)) =>
        Some((requested, left, right))
      case (Side.Right, Plan.RightOuterJoinOp(left, right, requested)) =>
        Some((requested, left, right))
      case (Side.Full, Plan.FullOuterJoinOp(left, right, requested)) =>
        Some((requested, left, right))
      case _ => None

  private def strategyAccepts(strategy: Strategy, requested: Option[Plan.JoinStrategy]): Boolean =
    (strategy, requested) match
      case (Strategy.Broadcast, Some(Plan.JoinStrategy.Broadcast)) => true
      case (Strategy.Hash, _) => JoinLowering.acceptsShuffleHash(requested)
      case (Strategy.SortMerge, Some(Plan.JoinStrategy.SortMerge)) => true
      case _ => false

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
