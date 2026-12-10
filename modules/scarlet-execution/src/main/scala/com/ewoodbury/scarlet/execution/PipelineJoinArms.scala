package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.*
import com.ewoodbury.scarlet.core.Plan

import ColumnarInterpreter.{Columns, interpretAt, longPairsOf, pairsOf}

/**
 * Joins that call [[ColumnPipeline]] and return [[ColumnarInterpreter.Columns]].
 *
 * Long hash, long sort-merge, string sort-merge, int sort-merge, broadcast inner, and string inner
 * broadcast live here. Int outer joins live in [[IntOuterArms]]. Long and string outer joins live
 * in [[OuterArms]]. Int and string shuffle-hash stay in [[JoinArms]] and [[StringJoinArms]]. The
 * string-hash case stays in [[ColumnarInterpreter]].
 */
private[execution] object PipelineJoinArms:

  def longInner(
      left: Plan[_],
      right: Plan[_],
      leftOp: PhysicalOp,
      rightOp: PhysicalOp,
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Columns =
    val leftBatches = longPairsOf(
      interpretAt(left, leftOp, selectedPartition, preserveAbsence, ordinals),
    )
    val rightBatches = longPairsOf(
      interpretAt(right, rightOp, selectedPartition, preserveAbsence, ordinals),
    )
    // A clear validity bit is a null value, not an absence bit. The matched row is kept.
    Columns.LongTriples(
      ColumnPipeline.longInnerJoin(
        leftBatches,
        rightBatches,
        ColumnarPlanner.shuffleWidth,
        ColumnarPlanner.parallelism,
        ColumnarPlanner.batchSize,
      ),
    )

  def longSortMerge(
      left: Plan[_],
      right: Plan[_],
      leftOp: PhysicalOp,
      rightOp: PhysicalOp,
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Columns =
    // A clear validity bit is a null value, not an absence bit. The matched row is kept.
    // Over the budget, with spill on, the pipeline throws and writes nothing.
    Columns.LongTriples(
      LongOuterPipeline.sortMergeInnerJoin(
        longPairsOf(interpretAt(left, leftOp, selectedPartition, preserveAbsence, ordinals)),
        longPairsOf(interpretAt(right, rightOp, selectedPartition, preserveAbsence, ordinals)),
        ColumnarPlanner.shuffleWidth,
        ColumnarPlanner.parallelism,
        ColumnarPlanner.batchSize,
      ),
    )

  def stringSortMerge(
      left: Plan[_],
      right: Plan[_],
      leftOp: PhysicalOp,
      rightOp: PhysicalOp,
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Columns =
    // A clear validity bit is a null value, not an absence bit. The matched row is kept.
    // Over the budget, with spill on, the pipeline throws and writes nothing.
    Columns.StringTriples(
      StringOuterPipeline.sortMergeInnerJoin(
        StringPairWalk.batches(
          interpretAt(left, leftOp, selectedPartition, preserveAbsence, ordinals),
        ),
        StringPairWalk.batches(
          interpretAt(right, rightOp, selectedPartition, preserveAbsence, ordinals),
        ),
        ColumnarPlanner.shuffleWidth,
        ColumnarPlanner.parallelism,
        ColumnarPlanner.batchSize,
      ),
    )

  def sortMergeInner(
      left: Plan[_],
      right: Plan[_],
      leftOp: PhysicalOp,
      rightOp: PhysicalOp,
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Columns =
    Columns.Triples(
      ColumnPipeline.sortMergeJoin(
        pairsOf(interpretAt(left, leftOp, selectedPartition, preserveAbsence, ordinals)),
        pairsOf(interpretAt(right, rightOp, selectedPartition, preserveAbsence, ordinals)),
        ColumnarPlanner.shuffleWidth,
        ColumnarPlanner.parallelism,
        ColumnarPlanner.batchSize,
      ),
    )

  def broadcastInner(
      left: Plan[_],
      right: Plan[_],
      leftOp: PhysicalOp,
      rightOp: PhysicalOp,
      buildSide: PhysicalOp.BuildSide,
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Columns =
    val leftBatches = pairsOf(
      interpretAt(left, leftOp, selectedPartition, preserveAbsence, ordinals),
    )
    val rightBatches = pairsOf(
      interpretAt(right, rightOp, selectedPartition, preserveAbsence, ordinals),
    )
    val (probe, build) = buildSide match
      case PhysicalOp.BuildSide.Right => (leftBatches, rightBatches)
      case PhysicalOp.BuildSide.Left => (rightBatches, leftBatches)
    val joined = ColumnPipeline.broadcastJoin(
      probe,
      build,
      ColumnarPlanner.parallelism,
      ColumnarPlanner.activeConf.broadcastBuildBudgetBytes,
    )
    // The kernel writes (key, probe value, build value). Building the left child makes that
    // (key, right, left), so the value columns are swapped back to (key, left, right).
    val ordered = buildSide match
      case PhysicalOp.BuildSide.Right => joined
      case PhysicalOp.BuildSide.Left => ColumnBatches.swapValueColumns(joined)
    Columns.Triples(ordered)

  def broadcastInnerLong(
      left: Plan[_],
      right: Plan[_],
      leftOp: PhysicalOp,
      rightOp: PhysicalOp,
      buildSide: PhysicalOp.BuildSide,
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Columns =
    val leftBatches = longPairsOf(
      interpretAt(left, leftOp, selectedPartition, preserveAbsence, ordinals),
    )
    val rightBatches = longPairsOf(
      interpretAt(right, rightOp, selectedPartition, preserveAbsence, ordinals),
    )
    val (probe, build) = buildSide match
      case PhysicalOp.BuildSide.Right => (leftBatches, rightBatches)
      case PhysicalOp.BuildSide.Left => (rightBatches, leftBatches)
    val joined =
      if (probe.isEmpty) then Vector.empty[ColumnBatch]
      else
        val rows = build.iterator.map(_.length.toLong).sum
        if (rows > 0L) then
          require(rows <= Int.MaxValue.toLong, s"build side has $rows rows")
          val count = rows.toInt
          val estimate = LongHashJoin.retainedBuildBytes(count)
          val budget = ColumnarPlanner.activeConf.broadcastBuildBudgetBytes
          if (estimate > budget) then
            throw new IllegalStateException(
              s"broadcast build table retains about $estimate bytes for $count rows, above the budget of $budget bytes",
            )
        val buildBatch = ColumnBatches.concat(build)
        val table = HashJoin.JoinSide(buildBatch, key = 0, value = 1)
        probe.map { batch =>
          LongHashJoin.innerInt64(table, HashJoin.JoinSide(batch, key = 0, value = 1))
        }
    // innerInt64 writes (key, build value, probe value). The int broadcast kernel writes
    // (key, probe value, build value), so this swap is the other way around: building the
    // right child publishes (key, right, left) and has to be swapped back to (key, left, right).
    val ordered = buildSide match
      case PhysicalOp.BuildSide.Right => ColumnBatches.swapValueColumns(joined)
      case PhysicalOp.BuildSide.Left => joined
    Columns.LongTriples(ordered)

  def broadcastInnerString(
      left: Plan[_],
      right: Plan[_],
      leftOp: PhysicalOp,
      rightOp: PhysicalOp,
      buildSide: PhysicalOp.BuildSide,
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Columns =
    val leftBatches = StringPairWalk.batches(
      interpretAt(left, leftOp, selectedPartition, preserveAbsence, ordinals),
    )
    val rightBatches = StringPairWalk.batches(
      interpretAt(right, rightOp, selectedPartition, preserveAbsence, ordinals),
    )
    val (probe, build) = buildSide match
      case PhysicalOp.BuildSide.Right => (leftBatches, rightBatches)
      case PhysicalOp.BuildSide.Left => (rightBatches, leftBatches)
    val joined =
      if (probe.isEmpty) then Vector.empty[ColumnBatch]
      else
        val buildBatch = ColumnBatches.concat(build)
        val rows = buildBatch.length
        if (rows > 0) then
          val estimate = StringHashJoinSpill.retainedBytes(
            rows,
            StringHashCount.dictionaryEntries(buildBatch),
            StringHashCount.dictionaryBytes(buildBatch),
          )
          val budget = ColumnarPlanner.activeConf.broadcastBuildBudgetBytes
          if (estimate > budget) then
            throw new IllegalStateException(
              s"broadcast build table retains about $estimate bytes for $rows rows, above the budget of $budget bytes",
            )
        probe.map(batch => StringHashJoin.joinBucket(buildBatch, batch))
    // joinBucket writes (key, build value, probe value). Building the right child publishes
    // (key, right, left), so the value columns are swapped back to (key, left, right).
    val ordered = buildSide match
      case PhysicalOp.BuildSide.Right => ColumnBatches.swapValueColumns(joined)
      case PhysicalOp.BuildSide.Left => joined
    Columns.StringTriples(ordered)
