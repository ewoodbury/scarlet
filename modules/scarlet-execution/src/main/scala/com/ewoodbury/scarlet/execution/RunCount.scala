package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.*

import Executor.Columns
import RunNarrow.{longPairsOf, pairsOf}

/**
 * Int, long, and string `countByKey` on the stacks the SQL grouped-count bridge does not decode.
 *
 * A typed int-pair count over a stack [[CountByGroup]] decodes runs the SQL grouped-count kernel;
 * what reaches this arm is either a pair [[PhysicalOp.Project]] — counted from that project's
 * input morsels, where [[IntPairProject.adapt]] runs on every row, including a null key, and only
 * the projected key is stored — or a boxed source and the rest of the families, hashed from the
 * interpreted pairs by [[HashCount]]. The value column is not read, so a null value still counts,
 * and a null key is dropped. A long count publishes [[Columns.LongCounts]]; a string count
 * publishes [[Columns.StringPairs]]. The stored count is an `Int`. A null string key is dropped
 * and `""` is kept.
 */
private[execution] object RunCount:

  def columns(
      child: PhysicalOp,
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Columns =
    // Boundary guard: take refuses an aggregate, so a selector never reaches this arm.
    require(selectedPartition.isEmpty, "a partition selector cannot run an aggregate")
    val in = KeyedIn.at(child, selectedPartition, preserveAbsence, ordinals)
    import in.{batchSize, width, workers}
    KindTable.requirePair(child, "countByKey") match
      case KindTable.PairArm.IntPairs =>
        val counted = countProjected(in) match
          case Some(projected) => projected
          case None =>
            countedFromBatches(in)
        Columns.Pairs(counted)
      case KindTable.PairArm.LongPairs =>
        val counted = countAboveProjectedLong(in) match
          case Some(above) => above
          case None =>
            countProjectedLong(in) match
              case Some(projected) => projected
              case None =>
                in.select match
                  case Some(parts) => LongHashCount.byKeySelected(parts, width, workers, batchSize)
                  case None =>
                    val batches = longPairsOf(
                      in.interpret,
                    )
                    LongHashCount.byKey(batches, width, workers, batchSize)
        Columns.LongCounts(counted)
      case KindTable.PairArm.StringPairs =>
        // One project on a scan or a filter stack is counted without a pair batch. One key or
        // value slot above that project is counted the same way. A second map still publishes,
        // and byKey hashes those dictionaries. A null int is not a fallback.
        val counted = countAboveProjectedString(in) match
          case Some(above) => above
          case None =>
            countProjectedString(in) match
              case Some(projected) => projected
              case None =>
                in.select match
                  case Some(parts) =>
                    StringHashCount.byKeySelected(parts, width, workers, batchSize)
                  case None =>
                    val batches = StringPairWalk.batches(
                      in.interpret,
                    )
                    StringHashCount.byKey(batches, width, workers, batchSize)
        Columns.StringPairs(counted)

  /**
   * Present keys [[columns]] publishes for an int-pair source. Each occupied slot of the count
   * table is one row. A null key is absent here.
   */
  private[execution] def groupRows(
      child: PhysicalOp,
      ordinals: Set[Int],
  ): Long =
    columns(child, None, false, ordinals) match
      case Columns.Pairs(batches) => ColumnReduce.count(batches)
      case other =>
        throw new IllegalStateException(
          s"distinct key count expected int pairs, found $other",
        )

  /**
   * One pair project. The input is counted through [[IntPairProject.visitKeys]]. `None` when this
   * child is not that project. A null key is passed to the adapter. The value cell is not stored.
   */
  private def countProjected(in: KeyedIn): Option[Vector[ColumnBatch]] =
    import in.*
    KeyedPeel.bareProject(child).map { (under, fn) =>
      val adapted = IntPairProject.adapt(fn)
      val batches = KeyedPeel.readIntBatches(
        "countByKey",
        under,
        in,
        "pair project count expected int pairs",
      )
      ProjectedPairCount.count(batches, adapted, width, workers, batchSize)
    }

  /**
   * One long slot above one long-pair project. Filters under the project stay a survivor index
   * from [[PredicatePlan.compile]]: the ids are visited and the source columns are not compacted.
   * A scan has no index, so it counts the interpreted batches. That split is only this count. A
   * long reduce applies the under-steps per morsel instead. `None` when a second map sits under
   * the project, the step is not one long key or value, or the under-filters do not yield an
   * index. A null projected key is dropped. A null projected value still counts when the slot
   * keeps the key. [[LongHashCount.byKey]] is not called.
   */
  private def countAboveProjectedLong(in: KeyedIn): Option[Vector[ColumnBatch]] =
    KeyedPeel.aboveLongProject(in.child).flatMap { (under, fn, step) =>
      val adapted = LongPairProject.adapt(fn)
      if PredicatePlan.compile(under).isEmpty then countedScan(in, under, adapted, step)
      else indexedUnder(in, under, adapted, step)
    }

  /** The project sits on a scan. There is no survivor index to apply. */
  private def countedScan(
      in: KeyedIn,
      op: PhysicalOp,
      adapted: LongPairProject.LongPairMap,
      step: Selection.Step,
  ): Option[Vector[ColumnBatch]] =
    import in.*
    val batches = KeyedPeel.readLongBatches(
      "countByKey",
      op,
      in,
      "pair project count expected long pairs",
    )
    Some(ProjectedLongPairCount.countFiltered(batches, adapted, step, width, workers, batchSize))

  /**
   * Filters under the project. `None` when the stack does not yield a survivor index, so the
   * caller does not compact those columns.
   */
  private def indexedUnder(
      in: KeyedIn,
      op: PhysicalOp,
      adapted: LongPairProject.LongPairMap,
      step: Selection.Step,
  ): Option[Vector[ColumnBatch]] =
    val selected =
      KeyedPeel.nullPairs("countByKey")(
        FilterChain.selected(op, in.selectedPartition, in.preserveAbsence, in.ordinals),
      )
    selected.map { parts =>
      ProjectedLongPairCount.countSelected(
        parts,
        adapted,
        step,
        in.width,
        in.workers,
        in.batchSize,
      )
    }

  /**
   * One string key or int value above one string-pair project. The project's input is interpreted,
   * then each morsel is counted through [[StringPairProject.visitFiltered]]. `None` when a second
   * map sits under the project or the step is not one string key or int value. A null projected
   * key is dropped. A null projected value still counts when the slot keeps the key.
   * [[StringHashCount.byKey]] is not called.
   */
  private def countAboveProjectedString(in: KeyedIn): Option[Vector[ColumnBatch]] =
    import in.*
    KeyedPeel.aboveStringProject(child).map { (under, fn, step) =>
      val adapted = StringPairProject.adapt(fn)
      val batches = KeyedPeel.readStringBatches(
        "countByKey",
        under,
        in,
        "pair project count expected string pairs",
      )
      ProjectedStringPairCount.countFiltered(batches, adapted, step, width, workers, batchSize)
    }

  /**
   * One string-pair project on a scan or a string-pair filter stack. `None` when this child is not
   * that project. A filter above it has its own arm. A second map stays on
   * [[StringHashCount.byKey]]. A null key is passed to the adapter. The value cell is not stored.
   */
  private def countProjectedString(in: KeyedIn): Option[Vector[ColumnBatch]] =
    import in.*
    if !StringPairSlot.oneProject(child) then None
    else
      KeyedPeel.bareProject(child).map { (under, fn) =>
        val adapted = StringPairProject.adapt(fn)
        val batches = KeyedPeel.readStringBatches(
          "countByKey",
          under,
          in,
          "pair project count expected string pairs",
        )
        ProjectedStringPairCount.count(batches, adapted, width, workers, batchSize)
      }

  /**
   * One long-pair project. `None` when this child is not that project. A filter above it has its
   * own arm. A null key is passed to the adapter. The value cell is not stored.
   * [[LongHashCount.byKey]] is not called.
   */
  private def countProjectedLong(in: KeyedIn): Option[Vector[ColumnBatch]] =
    import in.*
    KeyedPeel.bareProject(child).map { (under, fn) =>
      val adapted = LongPairProject.adapt(fn)
      val batches = KeyedPeel.readLongBatches(
        "countByKey",
        under,
        in,
        "pair project count expected long pairs",
      )
      ProjectedLongPairCount.count(batches, adapted, width, workers, batchSize)
    }

  /**
   * Index path, then a full interpret. A boxed pair source whose first row witnesses `Kind.Pairs`
   * can still hold a null component later. The scan keeps that null absent, and this count does
   * not read the value column, so a null value still counts. The catch stays for a null the
   * selection itself throws.
   */
  private def countedFromBatches(in: KeyedIn): Vector[ColumnBatch] =
    import in.*
    val selectedParts = KeyedPeel.nullPairs("countByKey")(
      in.select,
    )
    selectedParts match
      case Some(parts) => HashCount.byKeySelected(parts, width, workers, batchSize)
      case None =>
        val batches =
          KeyedPeel.nullPairs("countByKey")(
            pairsOf(in.interpret),
          )
        HashCount.byKey(batches, width, workers, batchSize)
