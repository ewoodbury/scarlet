package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.*

import Executor.Columns
import RunColumns.interpretAt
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
   * One pair [[Plan.MapOp]]. The input of the project is interpreted, then each morsel is counted
   * through [[IntPairProject.visitKeys]]. `None` when this child is not that project. A null key
   * is passed to the adapter. The value cell is not stored.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Any"))
  private def countProjected(in: KeyedIn): Option[Vector[ColumnBatch]] =
    import in.*
    pairProject(child).map { (under, fn) =>
      val adapted = IntPairProject.adapt(fn)
      val columns =
        KeyedPeel.nullPairs("countByKey")(
          interpretAt(under, selectedPartition, preserveAbsence, ordinals),
        )
      columns match
        case Columns.Pairs(batches) =>
          ProjectedPairCount.count(batches, adapted, width, workers, batchSize)
        case _ =>
          throw new IllegalStateException("pair project count expected int pairs")
    }

  /**
   * One key or value slot directly above one long-pair project. The project's input is counted
   * through [[LongPairProject.visitFiltered]]. Filters under the project are a survivor index from
   * [[FilterChain.selected]]: the ids are visited and the source columns are not compacted. `None`
   * when a second map sits under the project, when the step is not one long key or value, or when
   * those under-filters do not yield an index. A null key and a null value are passed to the
   * adapter. A null projected key is dropped and the key predicate is not called. A null projected
   * value still counts when the slot keeps the key, and a value predicate is not called on it.
   * [[LongHashCount.byKey]] is not called.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Any"))
  private def countAboveProjectedLong(in: KeyedIn): Option[Vector[ColumnBatch]] =
    import in.*
    val matched = KeyedPeel.underSlot(child).collect {
      case PhysicalOp.Project(under, fn) if KeyedPeel.longPairs(child) =>
        (under, fn)
    }
    matched.flatMap { (under, fn) =>
      if (KeyedPeel.deeperMap(under)) then None
      else
        KeyedPeel.oneLongSlot(child).flatMap { step =>
          val adapted = LongPairProject.adapt(fn)
          PredicatePlan.compile(under) match
            case None =>
              countedScan(
                under,
                adapted,
                step,
                selectedPartition,
                preserveAbsence,
                ordinals,
                width,
                workers,
                batchSize,
              )
            case Some(_) =>
              indexedUnder(
                under,
                adapted,
                step,
                selectedPartition,
                preserveAbsence,
                ordinals,
                width,
                workers,
                batchSize,
              )
        }
    }

  /** The project sits on a scan. There is no survivor index to apply. */
  private def countedScan(
      op: PhysicalOp,
      adapted: LongPairProject.LongPairMap,
      step: Selection.Step,
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
      width: Int,
      workers: Int,
      batchSize: Int,
  ): Option[Vector[ColumnBatch]] =
    val columns =
      KeyedPeel.nullPairs("countByKey")(
        interpretAt(op, selectedPartition, preserveAbsence, ordinals),
      )
    columns match
      case Columns.LongPairs(batches) =>
        Some(
          ProjectedLongPairCount.countFiltered(
            batches,
            adapted,
            step,
            width,
            workers,
            batchSize,
          ),
        )
      case _ =>
        throw new IllegalStateException("pair project count expected long pairs")

  /**
   * Filters under the project. `None` when the stack does not yield a survivor index, so the
   * caller does not compact those columns.
   */
  private def indexedUnder(
      op: PhysicalOp,
      adapted: LongPairProject.LongPairMap,
      step: Selection.Step,
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
      width: Int,
      workers: Int,
      batchSize: Int,
  ): Option[Vector[ColumnBatch]] =
    val selected =
      KeyedPeel.nullPairs("countByKey")(
        FilterChain.selected(op, selectedPartition, preserveAbsence, ordinals),
      )
    selected.map { parts =>
      ProjectedLongPairCount.countSelected(parts, adapted, step, width, workers, batchSize)
    }

  /**
   * One key or value slot directly above one string-pair project. The project's input is counted
   * through [[StringPairProject.visitFiltered]]. Filters under the project are interpreted with
   * that input: each source morsel is projected, the slot is applied, and a present projected key
   * the slot keeps is inserted. `None` when a second map sits under the project, when the step is
   * not one string key or int value, or when the project is not on a scan or a string-pair filter
   * stack. A null key and a null value are passed to the adapter. A null projected key is dropped
   * and the key predicate is not called. A null projected value still counts when the slot keeps
   * the key, and a value predicate is not called on it. [[StringHashCount.byKey]] is not called. A
   * second slot and a second map are `None`.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Any"))
  private def countAboveProjectedString(in: KeyedIn): Option[Vector[ColumnBatch]] =
    import in.*
    val matched = KeyedPeel.underSlot(child).collect {
      case project @ PhysicalOp.Project(under, fn) if StringPairSlot.oneProject(project) =>
        (under, fn)
    }
    matched.flatMap { (under, fn) =>
      if (KeyedPeel.deeperMap(under)) then None
      else
        KeyedPeel.oneStringSlot(child).map { step =>
          val adapted = StringPairProject.adapt(fn)
          val columns =
            KeyedPeel.nullPairs("countByKey")(
              interpretAt(under, selectedPartition, preserveAbsence, ordinals),
            )
          columns match
            case Columns.StringPairs(batches) =>
              ProjectedStringPairCount.countFiltered(
                batches,
                adapted,
                step,
                width,
                workers,
                batchSize,
              )
            case _ =>
              throw new IllegalStateException("pair project count expected string pairs")
        }
    }

  /**
   * One string-pair [[Plan.MapOp]] on a scan or a string-pair filter stack. The input of the
   * project is interpreted, then each morsel is counted through [[StringPairProject.visitKeys]].
   * `None` when this child is not that project. A filter above it has its own arm. A second map
   * under it stays on [[StringHashCount.byKey]]. A null key is passed to the adapter. The value
   * cell is not stored.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Any"))
  private def countProjectedString(in: KeyedIn): Option[Vector[ColumnBatch]] =
    import in.*
    if (!StringPairSlot.oneProject(child)) then None
    else
      pairProject(child).map { (under, fn) =>
        val adapted = StringPairProject.adapt(fn)
        val columns =
          KeyedPeel.nullPairs("countByKey")(
            interpretAt(under, selectedPartition, preserveAbsence, ordinals),
          )
        columns match
          case Columns.StringPairs(batches) =>
            ProjectedStringPairCount.count(batches, adapted, width, workers, batchSize)
          case _ =>
            throw new IllegalStateException("pair project count expected string pairs")
      }

  /**
   * One long-pair [[Plan.MapOp]]. The input of the project is interpreted, then each morsel is
   * counted through [[LongPairProject.visitKeys]]. `None` when this child is not that project. A
   * filter above it has its own arm. A null key is passed to the adapter. The value cell is not
   * stored. [[LongHashCount.byKey]] is not called.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Any"))
  private def countProjectedLong(in: KeyedIn): Option[Vector[ColumnBatch]] =
    import in.*
    pairProject(child).map { (under, fn) =>
      val adapted = LongPairProject.adapt(fn)
      val columns =
        KeyedPeel.nullPairs("countByKey")(
          interpretAt(under, selectedPartition, preserveAbsence, ordinals),
        )
      columns match
        case Columns.LongPairs(batches) =>
          ProjectedLongPairCount.count(batches, adapted, width, workers, batchSize)
        case _ =>
          throw new IllegalStateException("pair project count expected long pairs")
    }

  /** The plan under a pair project and the function the interpreter would adapt. */
  @SuppressWarnings(Array("org.wartremover.warts.Any"))
  private def pairProject(
      child: PhysicalOp,
  ): Option[(PhysicalOp, Any)] =
    child match
      case PhysicalOp.Project(under, fn) => Some((under, fn))
      case _ => None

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
