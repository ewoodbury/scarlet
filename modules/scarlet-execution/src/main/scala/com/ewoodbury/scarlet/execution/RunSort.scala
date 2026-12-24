package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.IntPairArrays

import Executor.Columns

/**
 * Sort run arms of [[Executor]]. [[run]] is the collect arm of each sort form. The int-pair sort
 * by value descending then key ascending:
 *
 * [[sort]] is the full order for collect. [[take]] is a bounded heap of `n` rows. An owned
 * int-pair scan, with or without an int-slot filter stack, heaps directly over those arrays and
 * does not encode them. One int-pair project, one [[PhysicalOp.MapKey]], one key or value filter
 * immediately above that map, or one int [[PhysicalOp.MapValue]], on a scan or a filter stack, has
 * no survivor index. [[FilterChain.selected]] returns `None`, interpret publishes those pairs, and
 * [[IntTopN]] orders the batches. One key or value filter immediately above that project keeps the
 * index when it names the projected rows, and [[IntTopN]] orders those rows. A null input key
 * stays null, is not passed to the key function, and orders as zero. A null value stays null, is
 * not passed to `mapValues`, and orders as zero. Any other child selects, then heaps, and uses the
 * full sort when `n` covers every live row. A null value or key orders as zero and stays null.
 * Ties keep input order.
 */
@SuppressWarnings(Array("org.wartremover.warts.Throw"))
private[execution] object RunSort:

  /** The collect arm of each lowered [[PhysicalOp.Sort]]. */
  def run(op: PhysicalOp, selectedPartition: Option[Int], ordinals: Set[Int]): Columns = op match
    case PhysicalOp.Sort(child, SortForm.SortByIntValueDesc) =>
      // Boundary guard: take uses the heap arm, so a selector never reaches this collect path.
      require(selectedPartition.isEmpty, "a partition selector cannot run a sort")
      sort(child, ordinals)
    case PhysicalOp.Sort(child, SortForm.SortByIntKey) =>
      // Boundary guard: take runs the whole sort, so a selector never reaches this arm.
      require(selectedPartition.isEmpty, "a partition selector cannot run a sort")
      // The handoff copies the survivor index, drops those source batches, then radix-sorts.
      SelectedSort.intKey(child, ordinals)
    case PhysicalOp.Sort(child, SortForm.SortByLongKey) =>
      // Boundary guard: take runs the whole sort, so a selector never reaches this arm.
      require(selectedPartition.isEmpty, "a partition selector cannot run a sort")
      // The `None` path is a scan or one long-pair project. Those write both columns. One key or
      // value filter above that project keeps a survivor index of the projected batches. The slot
      // is not applied to the scan under the project. RankSplitLong sorts that index and does not
      // call visitKeys.
      SelectedSort.longKey(child, ordinals)
    case PhysicalOp.Sort(child, SortForm.SortByStringKey) =>
      // Boundary guard: take runs the whole sort, so a selector never reaches this arm.
      require(selectedPartition.isEmpty, "a partition selector cannot run a sort")
      // String-pair encode keeps a null key. A null key orders as "" and stays null. A filter
      // over a scan sorts survivor ids. The `None` path is a scan, one string-pair project, or
      // one key or value filter above that project. Those write both columns. StringRankSplit
      // sorts the published batches and does not call visitKeys. StringRankSplitRuns spills the
      // survivor index when the budget says so. Take decodes.
      val width = PhysicalPlanner.shuffleWidth
      val workers = PhysicalPlanner.parallelism
      val sorted = FilterChain.selected(
        child,
        selectedPartition = None,
        preserveAbsence = true,
        ordinals,
      ) match
        case Some(parts) =>
          StringRankSplitRuns.sortAndSplitSelected(
            parts,
            width,
            workers,
            PhysicalPlanner.activeConf,
          )
        case None =>
          val batches = StringPairWalk.batches(
            RunColumns.interpretAt(
              child,
              selectedPartition = None,
              preserveAbsence = true,
              ordinals,
            ),
          )
          StringRankSplitRuns.sortAndSplit(batches, width, workers, PhysicalPlanner.activeConf)
      Columns.StringPairs(sorted)
    case PhysicalOp.Sort(child, SortForm.SortByLongValueDesc) =>
      require(selectedPartition.isEmpty, "a partition selector cannot run a sort")
      Columns.LongPairs(
        ValueSort.longPairs(
          RunNarrow.longPairsOf(
            RunColumns.interpretAt(
              child,
              selectedPartition = None,
              preserveAbsence = true,
              ordinals,
            ),
          ),
          PhysicalPlanner.shuffleWidth,
        ),
      )
    case PhysicalOp.Sort(child, SortForm.SortByStringValueDesc) =>
      require(selectedPartition.isEmpty, "a partition selector cannot run a sort")
      Columns.StringPairs(
        ValueSort.stringPairs(
          StringPairWalk.batches(
            RunColumns.interpretAt(
              child,
              selectedPartition = None,
              preserveAbsence = true,
              ordinals,
            ),
          ),
          PhysicalPlanner.shuffleWidth,
        ),
      )
    case op if IntLongSortColumns.accepts(op) =>
      require(selectedPartition.isEmpty, "a partition selector cannot run a sort")
      IntLongSortColumns.dispatch(op, ordinals)
    case _ =>
      throw new IllegalStateException(
        s"no interpreter arm for ${op.shape}",
      )

  def sort(
      child: PhysicalOp,
      ordinals: Set[Int],
  ): Columns =
    Columns.Pairs(sorted(child, ordinals))

  def take(
      child: PhysicalOp,
      ordinals: Set[Int],
      n: Int,
  ): Vector[ColumnBatch] =
    ownedTake(child, ordinals, n) match
      case Some(batch) => Vector(batch)
      case None => Vector(prefix(child, ordinals, n))

  /**
   * Take over a dense owned int-pair scan or an int-slot filter stack on it. A boxed partition, a
   * row predicate, a map, and a long or string sort return None and stay on the encoded heap.
   */
  private def ownedTake(
      child: PhysicalOp,
      ordinals: Set[Int],
      n: Int,
  ): Option[ColumnBatch] =
    if (!ordinals.contains(0) || !ordinals.contains(1)) then None
    else
      for
        parts <- owned(child)
        stack <- ownedSteps(child)
      yield IntTopN.takeOwned(parts, stack, n, PhysicalPlanner.parallelism)

  /** Fully present int pairs under the filter stack; one boxed partition returns None. */
  private def owned(
      op: PhysicalOp,
  ): Option[Vector[(Array[Int], Array[Int])]] =
    PredicatePlan.childOf(op) match
      case PhysicalOp.Scan(PhysicalOp.Kind.Pairs, partitions) =>
        val found = partitions.map { partition =>
          partition.data match
            case pairs: IntPairArrays => Some((pairs.keys, pairs.values))
            case _ => None
        }
        if (found.forall(_.isDefined)) then Some(found.flatten.toVector) else None
      case _ => None

  /** Slot steps in source order, or Nil for a dense pair scan. */
  private def ownedSteps(
      op: PhysicalOp,
  ): Option[List[Selection.Step]] =
    PredicatePlan.compile(op) match
      case None =>
        op match
          case PhysicalOp.Scan(PhysicalOp.Kind.Pairs, _) => Some(Nil)
          case _ => None
      case Some(compiled) =>
        PredicatePlan.selectionSteps(compiled).flatMap { found =>
          if (found.nonEmpty && found.forall(ownedStep)) then Some(found.toList) else None
        }

  private def ownedStep(step: Selection.Step): Boolean = step match
    case Selection.Step.Int32(column, _) => column == 0 || column == 1
    case Selection.Step.Int64(_, _) | Selection.Step.Float64(_, _) | Selection.Step.Bool(_, _) |
        Selection.Step.Utf8(_, _) | Selection.Step.IntPair(_) | Selection.Step.LongPair(_) |
        Selection.Step.StringPair(_) | Selection.Step.IntTriple(_, _) =>
      false

  private def sorted(
      child: PhysicalOp,
      ordinals: Set[Int],
  ): Vector[ColumnBatch] =
    survivors(child, ordinals) match
      case Left(batches) => IntTopN.sortBatches(batches)
      case Right(selected) => IntTopN.sortSelected(selected)

  private def prefix(
      child: PhysicalOp,
      ordinals: Set[Int],
      n: Int,
  ): ColumnBatch =
    survivors(child, ordinals) match
      case Left(batches) => IntTopN.takeBatches(batches, n)
      case Right(selected) => IntTopN.takeSelected(selected, n)

  private def survivors(
      child: PhysicalOp,
      ordinals: Set[Int],
  ): Either[Vector[ColumnBatch], Vector[Selected]] =
    val selected = FilterChain.selected(
      child,
      selectedPartition = None,
      preserveAbsence = true,
      ordinals,
    )
    selected match
      case Some(parts) =>
        Right[Vector[ColumnBatch], Vector[Selected]](parts)
      case None =>
        Left[Vector[ColumnBatch], Vector[Selected]](
          pairBatches(
            RunColumns.interpretAt(
              child,
              selectedPartition = None,
              preserveAbsence = true,
              ordinals,
            ),
          ),
        )

  private def pairBatches(columns: Columns): Vector[ColumnBatch] =
    columns match
      case Columns.Pairs(parts) => parts
      case other =>
        throw new IllegalStateException(s"int value-desc sort expected int pairs, got $other")
