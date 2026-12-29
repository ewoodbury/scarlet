package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.*

import Executor.Columns
import RunColumns.interpretAt
import RunJoin.{accountBuild, accountSorted, rowCount}
import RunNarrow.{longPairsOf, pairsOf}

/**
 * Outer-join arms of [[Executor]]: `outer` dispatches a lowered [[PhysicalOp.TypedJoin]] for
 * `(Long, Long)` and `(String, Int)` pairs, and `intOuter` for `(Int, Int)` pairs. The inner,
 * probe-aggregate, and filter arms stay in [[RunJoin]].
 */
@SuppressWarnings(Array("org.wartremover.warts.Throw"))
private[execution] object RunOuterJoin:

  /**
   * Outer joins of `(Long, Long)` and `(String, Int)` pairs.
   *
   * Each arm forces `preserveAbsence` on and does not read the flag the caller passed. A null
   * value throws [[ColumnarFallback]] before the kernel. The kind's outer decode throws on a clear
   * validity bit that is not an absence mark, so the null cannot be emitted. Hash and broadcast
   * right outer run the left-outer kernel on swapped inputs and swap the value columns back once.
   * Sort-merge right does not swap again: [[OuterPipeline.sortMergeRightOuterJoin]] already
   * restored `(key, left, right)`.
   */

  private enum Side:
    case Left, Right, Full

  private enum Strategy:
    case Broadcast, Hash, SortMerge

  private final case class OuterKind(
      pipeline: OuterPipeline,
      pairsOf: Columns => Vector[ColumnBatch],
      /** Retained bytes of one side's build table, or of one sorted copy when sorting. */
      retained: Int => Long,
  )

  private val long = OuterKind(LongOuterPipeline, longPairsOf, LongHashJoin.retainedBuildBytes)
  private val string =
    OuterKind(
      StringOuterPipeline,
      StringPairWalk.batches,
      rows => if (rows <= 0) then 0L else rows.toLong * 32L + 1024L,
    )

  def outer(
      family: JoinNode.Family,
      place: PlanJoin.Place,
      how: JoinNode.How,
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
      case PlanJoin.Place.Left => Side.Left
      case PlanJoin.Place.Right => Side.Right
      case PlanJoin.Place.Full => Side.Full
      case PlanJoin.Place.Inner =>
        throw new IllegalStateException("outer join expected an outer place")
    val strategy = how match
      case JoinNode.How.Broadcast => Strategy.Broadcast
      case JoinNode.How.Hash => Strategy.Hash
      case JoinNode.How.SortMerge => Strategy.SortMerge
    val pipeline = kind.pipeline
    val leftBatches = pairs(kind, leftOp, selectedPartition, ordinals)
    val rightBatches = pairs(kind, rightOp, selectedPartition, ordinals)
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
        Columns.Outer(leftJoin(kind, pipeline, found, leftBatches, rightBatches), AbsentSide.Right)
      case (Side.Right, Strategy.SortMerge) =>
        val joined = accountBuild(
          kind.retained(rowCount(leftBatches)) + kind.retained(rowCount(rightBatches)),
        ) {
          pipeline.sortMergeRightOuterJoin(
            leftBatches,
            rightBatches,
            PhysicalPlanner.shuffleWidth,
            PhysicalPlanner.parallelism,
            PhysicalPlanner.batchSize,
          )
        }
        Columns.Outer(joined, AbsentSide.Left)
      case (Side.Right, found) =>
        // The right input is the probe. Absence moves with the left value.
        val joined = leftJoin(kind, pipeline, found, rightBatches, leftBatches)
        Columns.Outer(ColumnBatches.swapValueColumns(joined), AbsentSide.Left)
      case (Side.Full, found) =>
        Columns.Outer(fullJoin(kind, pipeline, found, leftBatches, rightBatches), AbsentSide.Both)

  private def pairs(
      kind: OuterKind,
      op: PhysicalOp,
      selectedPartition: Option[Int],
      ordinals: Set[Int],
  ): Vector[ColumnBatch] =
    kind.pairsOf(interpretAt(op, selectedPartition, preserveAbsence = true, ordinals))

  private def leftJoin(
      kind: OuterKind,
      pipeline: OuterPipeline,
      strategy: Strategy,
      probe: Vector[ColumnBatch],
      build: Vector[ColumnBatch],
  ): Vector[ColumnBatch] =
    val budget = PhysicalPlanner.activeConf.broadcastBuildBudgetBytes
    // Broadcast and hash retain the build side; sort-merge retains sorted copies of both sides.
    val retained =
      if (strategy == Strategy.SortMerge)
      then kind.retained(rowCount(probe)) + kind.retained(rowCount(build))
      else kind.retained(rowCount(build))
    accountBuild(retained) {
      strategy match
        case Strategy.Broadcast =>
          pipeline.broadcastLeftOuterJoin(probe, build, PhysicalPlanner.parallelism, budget)
        case Strategy.Hash =>
          pipeline.hashLeftOuterJoin(
            probe,
            build,
            PhysicalPlanner.shuffleWidth,
            PhysicalPlanner.parallelism,
            PhysicalPlanner.batchSize,
            budget,
          )
        case Strategy.SortMerge =>
          pipeline.sortMergeLeftOuterJoin(
            probe,
            build,
            PhysicalPlanner.shuffleWidth,
            PhysicalPlanner.parallelism,
            PhysicalPlanner.batchSize,
          )
    }

  /** The probe is the left input, so the kernel batch is already `(key, left, right)`. */
  private def fullJoin(
      kind: OuterKind,
      pipeline: OuterPipeline,
      strategy: Strategy,
      probe: Vector[ColumnBatch],
      build: Vector[ColumnBatch],
  ): Vector[ColumnBatch] =
    val budget = PhysicalPlanner.activeConf.broadcastBuildBudgetBytes
    // Broadcast and hash retain the build side; sort-merge retains sorted copies of both sides.
    val retained =
      if (strategy == Strategy.SortMerge)
      then kind.retained(rowCount(probe)) + kind.retained(rowCount(build))
      else kind.retained(rowCount(build))
    accountBuild(retained) {
      strategy match
        case Strategy.Broadcast =>
          pipeline.broadcastFullOuterJoin(probe, build, PhysicalPlanner.parallelism, budget)
        case Strategy.Hash =>
          pipeline.hashFullOuterJoin(
            probe,
            build,
            PhysicalPlanner.shuffleWidth,
            PhysicalPlanner.parallelism,
            PhysicalPlanner.batchSize,
            budget,
          )
        case Strategy.SortMerge =>
          pipeline.sortMergeFullOuterJoin(
            probe,
            build,
            PhysicalPlanner.shuffleWidth,
            PhysicalPlanner.parallelism,
            PhysicalPlanner.batchSize,
          )
    }

  /**
   * Outer joins of `(Int, Int)` pairs.
   *
   * Each arm forces `preserveAbsence` on and does not read the flag the caller passed. A null
   * value is a clear validity bit. The kernel copies it. Long and string outer joins live in
   * [[RunJoin]] and throw [[ColumnarFallback]] on a null value, so they are not this match. Hash
   * and broadcast right outer run the left-outer kernel on swapped inputs and swap the value
   * columns back once. Sort-merge right does not swap again:
   * [[ColumnPipeline.sortMergeRightOuterJoin]] already restored `(key, left, right)`.
   */

  def intOuter(
      place: PlanJoin.Place,
      how: JoinNode.How,
      leftOp: PhysicalOp,
      rightOp: PhysicalOp,
      ordinals: Set[Int],
  ): Columns =
    val side = place match
      case PlanJoin.Place.Left => Side.Left
      case PlanJoin.Place.Right => Side.Right
      case PlanJoin.Place.Full => Side.Full
      case PlanJoin.Place.Inner =>
        throw new IllegalStateException("int outer join expected an outer place")
    val strategy = how match
      case JoinNode.How.Broadcast => Strategy.Broadcast
      case JoinNode.How.Hash => Strategy.Hash
      case JoinNode.How.SortMerge => Strategy.SortMerge
    val (leftBatches, rightBatches) = outerSides(leftOp, rightOp, None, ordinals)
    (side, strategy) match
      case (Side.Left, Strategy.Broadcast) =>
        leftOuter(leftBatches, rightBatches)(broadcastLeftJoin)
      case (Side.Left, Strategy.Hash) => leftOuter(leftBatches, rightBatches)(hashLeftJoin)
      case (Side.Left, Strategy.SortMerge) =>
        leftOuter(leftBatches, rightBatches)(sortMergeLeftJoin)
      case (Side.Right, Strategy.Broadcast) => broadcastRight(leftBatches, rightBatches)
      case (Side.Right, Strategy.Hash) => hashRight(leftBatches, rightBatches)
      case (Side.Right, Strategy.SortMerge) => sortMergeRight(leftBatches, rightBatches)
      case (Side.Full, Strategy.Broadcast) => broadcastFull(leftBatches, rightBatches)
      case (Side.Full, Strategy.Hash) => hashFull(leftBatches, rightBatches)
      case (Side.Full, Strategy.SortMerge) => sortMergeFull(leftBatches, rightBatches)

  private def outerSides(
      leftOp: PhysicalOp,
      rightOp: PhysicalOp,
      selectedPartition: Option[Int],
      ordinals: Set[Int],
  ): (Vector[ColumnBatch], Vector[ColumnBatch]) =
    val leftBatches =
      pairsOf(interpretAt(leftOp, selectedPartition, preserveAbsence = true, ordinals))
    val rightBatches =
      pairsOf(interpretAt(rightOp, selectedPartition, preserveAbsence = true, ordinals))
    (leftBatches, rightBatches)

  private def leftOuter(
      probe: Vector[ColumnBatch],
      build: Vector[ColumnBatch],
  )(join: (Vector[ColumnBatch], Vector[ColumnBatch]) => Vector[ColumnBatch]): Columns =
    // preserveAbsence keeps null keys. The left input is the probe side; the right input is
    // the build side. A null value is a clear validity bit and the kernel copies it, writing
    // (key, probe value, build value) — already (key, left, right). The build value's absence
    // bit is set only for a missing partner, and its validity bit stays clear.
    Columns.Outer(join(probe, build), AbsentSide.Right)

  private def broadcastLeftJoin(
      probe: Vector[ColumnBatch],
      build: Vector[ColumnBatch],
  ): Vector[ColumnBatch] =
    accountBuild(rowCount(build), HashJoin.retainedBuildBytes) {
      ColumnPipeline.broadcastOuterKeepNull(
        probe,
        build,
        PhysicalPlanner.parallelism,
        PhysicalPlanner.activeConf.broadcastBuildBudgetBytes,
      )
    }

  private def hashLeftJoin(
      probe: Vector[ColumnBatch],
      build: Vector[ColumnBatch],
  ): Vector[ColumnBatch] =
    // The left exchange carries a null key; the right exchange drops one.
    accountBuild(rowCount(build), HashJoin.retainedBuildBytes) {
      ColumnPipeline.hashLeftOuterJoin(
        probe,
        build,
        PhysicalPlanner.shuffleWidth,
        PhysicalPlanner.parallelism,
        PhysicalPlanner.batchSize,
        PhysicalPlanner.activeConf.broadcastBuildBudgetBytes,
      )
    }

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
      accountBuild(rowCount(buildBatches), HashJoin.retainedBuildBytes) {
        ColumnPipeline.broadcastOuterKeepNull(
          probeBatches,
          buildBatches,
          PhysicalPlanner.parallelism,
          PhysicalPlanner.activeConf.broadcastBuildBudgetBytes,
        )
      }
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
      accountBuild(rowCount(buildBatches), HashJoin.retainedBuildBytes) {
        ColumnPipeline.hashLeftOuterJoin(
          probeBatches,
          buildBatches,
          PhysicalPlanner.shuffleWidth,
          PhysicalPlanner.parallelism,
          PhysicalPlanner.batchSize,
          PhysicalPlanner.activeConf.broadcastBuildBudgetBytes,
        )
      }
    }

  private def broadcastFull(
      leftBatches: Vector[ColumnBatch],
      rightBatches: Vector[ColumnBatch],
  ): Columns =
    // preserveAbsence keeps null keys. The left input is the probe. The right input is the build.
    fullOuter(leftBatches, rightBatches) { (probeBatches, buildBatches) =>
      accountBuild(rowCount(buildBatches), HashJoin.retainedBuildBytes) {
        ColumnPipeline.broadcastFullOuterJoin(
          probeBatches,
          buildBatches,
          PhysicalPlanner.parallelism,
          PhysicalPlanner.activeConf.broadcastBuildBudgetBytes,
        )
      }
    }

  private def hashFull(
      leftBatches: Vector[ColumnBatch],
      rightBatches: Vector[ColumnBatch],
  ): Columns =
    // preserveAbsence keeps null keys. Both exchanges carry a null key. The right input is the
    // build side. A null build key is carried outside the table.
    fullOuter(leftBatches, rightBatches) { (probeBatches, buildBatches) =>
      accountBuild(rowCount(buildBatches), HashJoin.retainedBuildBytes) {
        ColumnPipeline.hashFullOuterJoin(
          probeBatches,
          buildBatches,
          PhysicalPlanner.shuffleWidth,
          PhysicalPlanner.parallelism,
          PhysicalPlanner.batchSize,
          PhysicalPlanner.activeConf.broadcastBuildBudgetBytes,
        )
      }
    }

  private def sortMergeLeftJoin(
      probe: Vector[ColumnBatch],
      build: Vector[ColumnBatch],
  ): Vector[ColumnBatch] =
    // The left exchange carries a null key; the right exchange drops one.
    accountSorted(probe, build, SortMergeRuns.retainedBytes) {
      ColumnPipeline.sortMergeLeftOuterJoin(
        probe,
        build,
        PhysicalPlanner.shuffleWidth,
        PhysicalPlanner.parallelism,
        PhysicalPlanner.batchSize,
      )
    }

  private def sortMergeRight(
      leftBatches: Vector[ColumnBatch],
      rightBatches: Vector[ColumnBatch],
  ): Columns =
    // preserveAbsence keeps null keys. The kernel swaps the value columns back. Do not swap
    // again here. A null value is a clear validity bit on either column. The kernel copies it.
    // Absence is the left value's absence bit, set only for a missing partner.
    Columns.Outer(
      accountSorted(leftBatches, rightBatches, SortMergeRuns.retainedBytes) {
        ColumnPipeline.sortMergeRightOuterJoin(
          leftBatches,
          rightBatches,
          PhysicalPlanner.shuffleWidth,
          PhysicalPlanner.parallelism,
          PhysicalPlanner.batchSize,
        )
      },
      AbsentSide.Left,
    )

  private def sortMergeFull(
      leftBatches: Vector[ColumnBatch],
      rightBatches: Vector[ColumnBatch],
  ): Columns =
    // preserveAbsence keeps null keys. Both exchanges carry a null key.
    fullOuter(leftBatches, rightBatches) { (probeBatches, buildBatches) =>
      accountSorted(probeBatches, buildBatches, SortMergeRuns.retainedBytes) {
        ColumnPipeline.sortMergeFullOuterJoin(
          probeBatches,
          buildBatches,
          PhysicalPlanner.shuffleWidth,
          PhysicalPlanner.parallelism,
          PhysicalPlanner.batchSize,
        )
      }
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
