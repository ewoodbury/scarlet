package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.EngineConfig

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
      child: PhysicalOp,
      ordinals: Set[Int],
  ): Executor.Columns =
    dispatch(
      child,
      ordinals,
      RunNarrow.pairsOf,
      RankSplitRuns.fitsSelected,
      RankSplit.stageSelected,
      RankSplit.finishSelected,
      RankSplitRuns.sortAndSplit,
      RankSplitRuns.sortAndSplitSelected,
      Executor.Columns.Pairs.apply,
    )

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
    dispatch(
      child,
      ordinals,
      RunNarrow.longPairsOf,
      RankSplitLongRuns.fitsSelected,
      RankSplitLong.stageSelected,
      RankSplitLong.finishSelected,
      RankSplitLongRuns.sortAndSplit,
      RankSplitLongRuns.sortAndSplitSelected,
      Executor.Columns.LongPairs.apply,
    )

  /** The shared selection dispatch: no selection sorts the interpreted batches, a fitting
    * selection stages and finishes, and the rest sort-and-split the selection. */
  private def dispatch[K](
      child: PhysicalOp,
      ordinals: Set[Int],
      pairsOf: Executor.Columns => Vector[ColumnBatch],
      fits: (Option[Vector[Selected]], EngineConfig) => Boolean,
      stage: (Option[Vector[Selected]], Int) => RankSplitCore.SelectedRun[K],
      finish: (RankSplitCore.SelectedRun[K], Int) => Vector[ColumnBatch],
      sortAndSplit: (Vector[ColumnBatch], Int, Int, EngineConfig) => Vector[ColumnBatch],
      sortAndSplitSelected: (Vector[Selected], Int, Int, EngineConfig) => Vector[ColumnBatch],
      wrap: Vector[ColumnBatch] => Executor.Columns,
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
        sortAndSplit(
          pairsOf(
            RunColumns.interpretAt(
              child,
              selectedPartition = None,
              preserveAbsence = true,
              ordinals,
            ),
          ),
          width,
          workers,
          PhysicalPlanner.activeConf,
        )
      else if fits(selectedOpt, PhysicalPlanner.activeConf) then
        val staged = stage(selectedOpt, workers)
        selectedOpt = None
        finish(staged, width)
      else
        sortAndSplitSelected(
          selectedOpt.getOrElse(noSelection),
          width,
          workers,
          PhysicalPlanner.activeConf,
        )
    wrap(sorted)

  private def noSelection: Vector[Selected] =
    throw new IllegalArgumentException("sortAndSplitSelected needs at least one batch")
