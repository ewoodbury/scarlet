package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.*
import com.ewoodbury.scarlet.core.Plan

/**
 * Selected rank split for an int or long key sort.
 *
 * [[FilterChain.selected]] keeps the survivor index and the source batches. The in-memory path
 * copies that prefix, then drops the [[scala.Option]] that owns the selections, and only then
 * allocates the radix scratch. A named local that still pointed at the selections would keep those
 * batches alive through the scratch and the merge. Spill still reads the selections: that path
 * writes one run at a time and does not hold every radix scratch at once.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[execution] object SelectedSort:

  /**
   * Int `sortByIntKey` over a filter selection, a scan, one pair project on that scan or filter
   * stack, one key or value filter immediately above that project, one [[PhysicalOp.MapKey]] on
   * that scan or filter stack, or one key or value filter immediately above that map. A null key
   * orders as zero and stays null. A null value stays null. A slot-filter stack sorts survivor ids
   * and does not gather before this split. The index is over the child [[FilterChain.selected]]
   * interprets. That child is the project, so the slot sees the projected pairs and not the scan
   * under them. The `None` path interprets the child. A pair project writes both columns there. A
   * key map writes both columns there. A slot above that map filters those pairs. A null input key
   * stays null and is not passed to the key function or a key predicate. [[RankSplit]] sorts those
   * batches. This does not call `visitKeys`. Over the budget, with spill on, the survivor index is
   * written and dropped rows are not. A project, key-map, or slot above that map has no survivor
   * index, so that path does not spill the index.
   */
  def intKey(
      source: Plan[(Int, Int)],
      child: PhysicalOp,
      ordinals: Set[Int],
  ): ColumnarInterpreter.Columns =
    val width = ColumnarPlanner.shuffleWidth
    val workers = ColumnarPlanner.parallelism
    val scanStarted = System.nanoTime()
    var selectedOpt = FilterChain.selected(
      source,
      child,
      selectedPartition = None,
      preserveAbsence = true,
      ordinals,
    )
    val sorted =
      if selectedOpt.isEmpty then
        val batches = ColumnarInterpreter.pairsOf(
          ColumnarInterpreter.interpretAt(
            source,
            child,
            selectedPartition = None,
            preserveAbsence = true,
            ordinals,
          ),
        )
        RankSplitTrace.addScan(System.nanoTime() - scanStarted)
        RankSplitRuns.sortAndSplit(batches, width, workers, ColumnarPlanner.activeConf)
      else
        RankSplitTrace.addScan(System.nanoTime() - scanStarted)
        if RankSplitRuns.fitsSelected(selectedOpt, ColumnarPlanner.activeConf) then
          val staged = RankSplit.stageSelected(selectedOpt, workers)
          selectedOpt = None
          RankSplit.finishSelected(staged, width)
        else
          RankSplitRuns.sortAndSplitSelected(
            selectedOpt.getOrElse(noSelection),
            width,
            workers,
            ColumnarPlanner.activeConf,
          )
    ColumnarInterpreter.Columns.Pairs(sorted)

  /**
   * Long `sortByLongKey`. Same handoff as [[intKey]]. A null key orders as zero and stays null.
   * The `None` path interprets the child. One long-pair project writes both columns there, and
   * [[RankSplitLong]] sorts those batches. One key or value filter above that project keeps a
   * survivor index of the projected batches. The slot is not applied to the scan under the
   * project. [[RankSplitLong]] sorts that index. This does not call `visitKeys`. A project child
   * has no survivor index, so that path does not spill the index. `preserveAbsence` is passed for
   * symmetry with the int sort. It does not change the long encode.
   */
  def longKey(
      source: Plan[(Long, Long)],
      child: PhysicalOp,
      ordinals: Set[Int],
  ): ColumnarInterpreter.Columns =
    val width = ColumnarPlanner.shuffleWidth
    val workers = ColumnarPlanner.parallelism
    var selectedOpt = FilterChain.selected(
      source,
      child,
      selectedPartition = None,
      preserveAbsence = true,
      ordinals,
    )
    val sorted =
      if selectedOpt.isEmpty then
        val batches = ColumnarInterpreter.longPairsOf(
          ColumnarInterpreter.interpretAt(
            source,
            child,
            selectedPartition = None,
            preserveAbsence = true,
            ordinals,
          ),
        )
        RankSplitLongRuns.sortAndSplit(batches, width, workers, ColumnarPlanner.activeConf)
      else if RankSplitLongRuns.fitsSelected(selectedOpt, ColumnarPlanner.activeConf) then
        val staged = RankSplitLong.stageSelected(selectedOpt, workers)
        selectedOpt = None
        RankSplitLong.finishSelected(staged, width)
      else
        RankSplitLongRuns.sortAndSplitSelected(
          selectedOpt.getOrElse(noSelection),
          width,
          workers,
          ColumnarPlanner.activeConf,
        )
    ColumnarInterpreter.Columns.LongPairs(sorted)

  private def noSelection: Vector[Selected] =
    throw new IllegalArgumentException("sortAndSplitSelected needs at least one batch")
