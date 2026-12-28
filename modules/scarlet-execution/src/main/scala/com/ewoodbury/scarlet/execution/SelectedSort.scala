package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.*

/**
 * Selected rank split for an int or long key sort.
 *
 * [[FilterChain.selected]] keeps the survivor index and the source batches. The in-memory path
 * copies that prefix, then drops the [[scala.Option]] that owns the selections, and only then
 * allocates the radix scratch. A named local that still pointed at the selections would keep those
 * batches alive through the scratch and the merge. Spill still reads the selections: that path
 * writes one run at a time and does not hold every radix scratch at once.
 *
 * The in-memory paths reserve their working set against the active query's memory account: the
 * input batches or the selected survivors, the sorted copy, and the split copies, charged as three
 * copies of the retained-input estimate. The caller reserves nothing for the live input, so the
 * sort reserves it here. A refused reservation releases when the sort returns or fails, and with
 * spilling off it fails the query instead of spilling. A path that spills on budget keeps its
 * budget gate and reserves nothing.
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
      child: PhysicalOp,
      ordinals: Set[Int],
  ): Executor.Columns =
    val width = PhysicalPlanner.shuffleWidth
    val workers = PhysicalPlanner.parallelism
    var selectedOpt = FilterChain.selected(
      child,
      selectedPartition = None,
      preserveAbsence = true,
      ordinals,
    )
    val sorted =
      if selectedOpt.isEmpty then
        val batches = RunNarrow.pairsOf(
          RunColumns.interpretAt(
            child,
            selectedPartition = None,
            preserveAbsence = true,
            ordinals,
          ),
        )
        reserveUnlessSpill(
          workingSet(RankSplitRuns.retainedBytes(batches)),
          RankSplitRuns.exceeds(batches, PhysicalPlanner.activeConf),
        ) {
          RankSplitRuns.sortAndSplit(batches, width, workers, PhysicalPlanner.activeConf)
        }
      else if RankSplitRuns.fitsSelected(selectedOpt, PhysicalPlanner.activeConf) then
        withSortReservation(workingSet(intSelectedBytes(selectedOpt))) {
          val staged = RankSplit.stageSelected(selectedOpt, workers)
          selectedOpt = None
          RankSplit.finishSelected(staged, width)
        }
      else
        RankSplitRuns.sortAndSplitSelected(
          selectedOpt.getOrElse(noSelection),
          width,
          workers,
          PhysicalPlanner.activeConf,
        )
    Executor.Columns.Pairs(sorted)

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
      child: PhysicalOp,
      ordinals: Set[Int],
  ): Executor.Columns =
    val width = PhysicalPlanner.shuffleWidth
    val workers = PhysicalPlanner.parallelism
    var selectedOpt = FilterChain.selected(
      child,
      selectedPartition = None,
      preserveAbsence = true,
      ordinals,
    )
    val sorted =
      if selectedOpt.isEmpty then
        val batches = RunNarrow.longPairsOf(
          RunColumns.interpretAt(
            child,
            selectedPartition = None,
            preserveAbsence = true,
            ordinals,
          ),
        )
        reserveUnlessSpill(
          workingSet(RankSplitLongRuns.retainedLongBytes(batches)),
          RankSplitLongRuns.exceeds(batches, PhysicalPlanner.activeConf),
        ) {
          RankSplitLongRuns.sortAndSplit(batches, width, workers, PhysicalPlanner.activeConf)
        }
      else if RankSplitLongRuns.fitsSelected(selectedOpt, PhysicalPlanner.activeConf) then
        withSortReservation(workingSet(longSelectedBytes(selectedOpt))) {
          val staged = RankSplitLong.stageSelected(selectedOpt, workers)
          selectedOpt = None
          RankSplitLong.finishSelected(staged, width)
        }
      else
        RankSplitLongRuns.sortAndSplitSelected(
          selectedOpt.getOrElse(noSelection),
          width,
          workers,
          PhysicalPlanner.activeConf,
        )
    Executor.Columns.LongPairs(sorted)

  /** Working set: input or survivors, sorted copy, and split copies. */
  private def workingSet(retained: Long): Long = retained + retained + retained

  private def intSelectedBytes(selected: Option[Vector[Selected]]): Long =
    selected match
      case Some(parts) => selectedBytes(parts, 9L, RankSplitRuns.HeaderAllowance)
      case None => 0L

  private def longSelectedBytes(selected: Option[Vector[Selected]]): Long =
    selected match
      case Some(parts) => selectedBytes(parts, 17L, RankSplitLongRuns.HeaderAllowance)
      case None => 0L

  /** Live-prefix charge, matching [[RankSplitRuns.retainedBytes]] per selected row. */
  private def selectedBytes(
      selected: Vector[Selected],
      rowBytes: Long,
      header: Long,
  ): Long =
    selected.iterator
      .filter(one => one.count > 0)
      .map(one => one.count.toLong * rowBytes + header)
      .sum

  private def withSortReservation[A](estimate: Long)(body: => A): A =
    PhysicalPlanner.activeQueryContext.memory.withReservation(estimate)(body)

  /** Reserves unless the sort spills on budget, which writes runs instead of holding copies. */
  private def reserveUnlessSpill[A](estimate: Long, spill: Boolean)(body: => A): A =
    if spill then body else withSortReservation(estimate)(body)

  private def noSelection: Vector[Selected] =
    throw new IllegalArgumentException("sortAndSplitSelected needs at least one batch")
