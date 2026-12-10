package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.*
import com.ewoodbury.scarlet.core.Plan

import ColumnarInterpreter.{Columns, interpretAt, pairsOf}

/**
 * Outer joins of `(Int, Int)` pairs.
 *
 * Each arm forces `preserveAbsence` on and does not read the flag the caller passed. A null value
 * is a clear validity bit. The kernel copies it. Long and string outer joins live in [[OuterArms]]
 * and throw [[ColumnarFallback]] on a null value, so they are not this match. Hash and broadcast
 * right outer run the left-outer kernel on swapped inputs and swap the value columns back once.
 * Sort-merge right does not swap again: [[ColumnPipeline.sortMergeRightOuterJoin]] already
 * restored `(key, left, right)`.
 */
private[execution] object IntOuterArms:

  private enum Side:
    case Left, Right, Full

  private enum Strategy:
    case Broadcast, Hash, SortMerge

  private final case class Matched(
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
    val (leftBatches, rightBatches) =
      sides(m.left, m.right, m.leftOp, m.rightOp, selectedPartition, ordinals)
    (m.side, m.strategy) match
      case (Side.Left, Strategy.Broadcast) => broadcastLeft(leftBatches, rightBatches)
      case (Side.Left, Strategy.Hash) => hashLeft(leftBatches, rightBatches)
      case (Side.Left, Strategy.SortMerge) => sortMergeLeft(leftBatches, rightBatches)
      case (Side.Right, Strategy.Broadcast) => broadcastRight(leftBatches, rightBatches)
      case (Side.Right, Strategy.Hash) => hashRight(leftBatches, rightBatches)
      case (Side.Right, Strategy.SortMerge) => sortMergeRight(leftBatches, rightBatches)
      case (Side.Full, Strategy.Broadcast) => broadcastFull(leftBatches, rightBatches)
      case (Side.Full, Strategy.Hash) => hashFull(leftBatches, rightBatches)
      case (Side.Full, Strategy.SortMerge) => sortMergeFull(leftBatches, rightBatches)

  private def matched(plan: Plan[_], op: PhysicalOp): Option[Matched] =
    for
      (side, strategy, leftOp, rightOp) <- shape(op)
      (requested, left, right) <- planInputs(side, plan)
      if strategyAccepts(strategy, requested)
    yield Matched(side, strategy, left, right, leftOp, rightOp)

  /** Hash and sort-merge children are exchanges. Broadcast children are not. */
  private def shape(op: PhysicalOp): Option[(Side, Strategy, PhysicalOp, PhysicalOp)] =
    import PhysicalOp.Exchange
    op match
      case PhysicalOp.BroadcastLeftOuter(l, r) =>
        Some((Side.Left, Strategy.Broadcast, l, r))
      case PhysicalOp.HashLeftOuter(Exchange(l), Exchange(r)) =>
        Some((Side.Left, Strategy.Hash, l, r))
      case PhysicalOp.SortMergeLeftOuter(Exchange(l), Exchange(r)) =>
        Some((Side.Left, Strategy.SortMerge, l, r))
      case PhysicalOp.BroadcastRightOuter(l, r) =>
        Some((Side.Right, Strategy.Broadcast, l, r))
      case PhysicalOp.HashRightOuter(Exchange(l), Exchange(r)) =>
        Some((Side.Right, Strategy.Hash, l, r))
      case PhysicalOp.SortMergeRightOuter(Exchange(l), Exchange(r)) =>
        Some((Side.Right, Strategy.SortMerge, l, r))
      case PhysicalOp.BroadcastFullOuter(l, r) =>
        Some((Side.Full, Strategy.Broadcast, l, r))
      case PhysicalOp.HashFullOuter(Exchange(l), Exchange(r)) =>
        Some((Side.Full, Strategy.Hash, l, r))
      case PhysicalOp.SortMergeFullOuter(Exchange(l), Exchange(r)) =>
        Some((Side.Full, Strategy.SortMerge, l, r))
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
    strategy match
      case Strategy.Broadcast => JoinLowering.acceptsBroadcast(requested)
      case Strategy.Hash => JoinLowering.acceptsShuffleHash(requested)
      case Strategy.SortMerge => JoinLowering.acceptsSortMerge(requested)

  private def sides(
      left: Plan[_],
      right: Plan[_],
      leftOp: PhysicalOp,
      rightOp: PhysicalOp,
      selectedPartition: Option[Int],
      ordinals: Set[Int],
  ): (Vector[ColumnBatch], Vector[ColumnBatch]) =
    val leftBatches =
      pairsOf(interpretAt(left, leftOp, selectedPartition, preserveAbsence = true, ordinals))
    val rightBatches =
      pairsOf(interpretAt(right, rightOp, selectedPartition, preserveAbsence = true, ordinals))
    (leftBatches, rightBatches)

  private def broadcastLeft(probe: Vector[ColumnBatch], build: Vector[ColumnBatch]): Columns =
    // preserveAbsence keeps null keys. It is not the probe side. The right input is the build.
    // A null value is a clear validity bit. The kernel copies it and writes
    // (key, probe value, build value). The probe side is the left input, so the batch is already
    // (key, left, right). The build value's absence bit is set only for a missing partner, and
    // its validity bit stays clear. Do not swap: the probe is already the left input.
    val joined = ColumnPipeline.broadcastOuterKeepNull(
      probe,
      build,
      ColumnarPlanner.parallelism,
      ColumnarPlanner.activeConf.broadcastBuildBudgetBytes,
    )
    Columns.Outer(joined, AbsentSide.Right)

  private def hashLeft(probe: Vector[ColumnBatch], build: Vector[ColumnBatch]): Columns =
    // preserveAbsence keeps null keys. The left input is the probe side. Its exchange carries a
    // null key. The right input is the build side. Its exchange drops a null key.
    // A null value is a clear validity bit. The kernel copies it and writes
    // (key, probe value, build value). The probe side is the left input, so the batch is already
    // (key, left, right). The build value's absence bit is set only for a missing partner, and
    // its validity bit stays clear.
    val joined = ColumnPipeline.hashLeftOuterJoin(
      probe,
      build,
      ColumnarPlanner.shuffleWidth,
      ColumnarPlanner.parallelism,
      ColumnarPlanner.batchSize,
      ColumnarPlanner.activeConf.broadcastBuildBudgetBytes,
    )
    Columns.Outer(joined, AbsentSide.Right)

  private def broadcastRight(
      leftBatches: Vector[ColumnBatch],
      rightBatches: Vector[ColumnBatch],
  ): Columns =
    // preserveAbsence keeps null keys. The left input is the build. The right input is the
    // probe, so unmatched right rows are kept.
    // A null value is a clear validity bit. The kernel copies it and writes
    // (key, probe value, build value). The probe is the right input and the build is the left,
    // so the columns arrive as (right, left). The swap restores (key, left, right). Absence is
    // the left value's absence bit, set only for a missing partner. Its validity bit stays clear.
    rightOuter(rightBatches, leftBatches) { (probeBatches, buildBatches) =>
      ColumnPipeline.broadcastOuterKeepNull(
        probeBatches,
        buildBatches,
        ColumnarPlanner.parallelism,
        ColumnarPlanner.activeConf.broadcastBuildBudgetBytes,
      )
    }

  private def hashRight(
      leftBatches: Vector[ColumnBatch],
      rightBatches: Vector[ColumnBatch],
  ): Columns =
    // preserveAbsence keeps null keys. The right input is the probe side. Its exchange carries
    // a null key. The left input is the build side. Its exchange drops a null key.
    // A null value is a clear validity bit. The kernel copies it and writes
    // (key, probe value, build value). The probe is the right input and the build is the left,
    // so the columns arrive as (right, left). The swap restores (key, left, right). Absence is
    // the left value's absence bit, set only for a missing partner. Its validity bit stays clear.
    rightOuter(rightBatches, leftBatches) { (probeBatches, buildBatches) =>
      ColumnPipeline.hashLeftOuterJoin(
        probeBatches,
        buildBatches,
        ColumnarPlanner.shuffleWidth,
        ColumnarPlanner.parallelism,
        ColumnarPlanner.batchSize,
        ColumnarPlanner.activeConf.broadcastBuildBudgetBytes,
      )
    }

  private def broadcastFull(
      leftBatches: Vector[ColumnBatch],
      rightBatches: Vector[ColumnBatch],
  ): Columns =
    // preserveAbsence keeps null keys. The left input is the probe. The right input is the build.
    fullOuter(leftBatches, rightBatches) { (probeBatches, buildBatches) =>
      ColumnPipeline.broadcastFullOuterJoin(
        probeBatches,
        buildBatches,
        ColumnarPlanner.parallelism,
        ColumnarPlanner.activeConf.broadcastBuildBudgetBytes,
      )
    }

  private def hashFull(
      leftBatches: Vector[ColumnBatch],
      rightBatches: Vector[ColumnBatch],
  ): Columns =
    // preserveAbsence keeps null keys. Both exchanges carry a null key. The right input is the
    // build side. A null build key is carried outside the table.
    fullOuter(leftBatches, rightBatches) { (probeBatches, buildBatches) =>
      ColumnPipeline.hashFullOuterJoin(
        probeBatches,
        buildBatches,
        ColumnarPlanner.shuffleWidth,
        ColumnarPlanner.parallelism,
        ColumnarPlanner.batchSize,
        ColumnarPlanner.activeConf.broadcastBuildBudgetBytes,
      )
    }

  private def sortMergeLeft(probe: Vector[ColumnBatch], build: Vector[ColumnBatch]): Columns =
    // preserveAbsence keeps null keys. The left exchange carries a null key. The right exchange
    // drops one. The kernel publishes (key, left, right).
    // A null value is a clear validity bit. The kernel copies it and writes (key, left, right).
    // The left input is not swapped. Absence is the right value's absence bit, set only for a
    // missing partner, and its validity bit stays clear. A stored 0 stays a present zero.
    Columns.Outer(
      ColumnPipeline.sortMergeLeftOuterJoin(
        probe,
        build,
        ColumnarPlanner.shuffleWidth,
        ColumnarPlanner.parallelism,
        ColumnarPlanner.batchSize,
      ),
      AbsentSide.Right,
    )

  private def sortMergeRight(
      leftBatches: Vector[ColumnBatch],
      rightBatches: Vector[ColumnBatch],
  ): Columns =
    // preserveAbsence keeps null keys. The kernel swaps the value columns back. Do not swap
    // again here. A null value is a clear validity bit on either column. The kernel copies it.
    // Absence is the left value's absence bit, set only for a missing partner.
    Columns.Outer(
      ColumnPipeline.sortMergeRightOuterJoin(
        leftBatches,
        rightBatches,
        ColumnarPlanner.shuffleWidth,
        ColumnarPlanner.parallelism,
        ColumnarPlanner.batchSize,
      ),
      AbsentSide.Left,
    )

  private def sortMergeFull(
      leftBatches: Vector[ColumnBatch],
      rightBatches: Vector[ColumnBatch],
  ): Columns =
    // preserveAbsence keeps null keys. Both exchanges carry a null key.
    fullOuter(leftBatches, rightBatches) { (probeBatches, buildBatches) =>
      ColumnPipeline.sortMergeFullOuterJoin(
        probeBatches,
        buildBatches,
        ColumnarPlanner.shuffleWidth,
        ColumnarPlanner.parallelism,
        ColumnarPlanner.batchSize,
      )
    }

  /**
   * Run the left-outer kernel with `probe` as the right input and `build` as the left input, then
   * restore `(key, left, right)`. The kernel writes `(key, probe value, build value)`, so the
   * value columns arrive as `(right, left)`. The build value's absence bit moves with the left
   * column. A null value is a clear validity bit. Shuffle-hash and broadcast both call this.
   * Sort-merge right swaps inside the kernel and does not swap again here.
   */
  private def rightOuter(
      probe: Vector[ColumnBatch],
      build: Vector[ColumnBatch],
  )(join: (Vector[ColumnBatch], Vector[ColumnBatch]) => Vector[ColumnBatch]): Columns =
    Columns.Outer(ColumnBatches.swapValueColumns(join(probe, build)), AbsentSide.Left)

  /**
   * Run a full outer join. The kernel writes `(key, probe value, build value)`. The probe is the
   * left input, so the batch is already `(key, left, right)`. A null value is a clear validity bit
   * on that value column and the row is kept. Either value's absence bit marks a missing partner,
   * and that bit stays clear. A null value is not that absence bit.
   */
  private def fullOuter(
      probe: Vector[ColumnBatch],
      build: Vector[ColumnBatch],
  )(join: (Vector[ColumnBatch], Vector[ColumnBatch]) => Vector[ColumnBatch]): Columns =
    Columns.Outer(join(probe, build), AbsentSide.Both)
