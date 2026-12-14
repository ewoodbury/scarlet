package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.*
import com.ewoodbury.scarlet.core.{AggKind, IntPairArrays}
import com.ewoodbury.scarlet.execution.schema.KernelChoice

import Executor.Columns
import RunColumns.interpretAt
import RunNarrow.pairsOf

/**
 * Aggregate run arms of [[Executor]]: [[run]] picks the kernel each lowered [[PhysicalOp.Agg]]
 * runs; the group, keys-of-group, and count-and-sum arms follow. The keyed `reduceByKey` arms live
 * in [[RunKeyedReduce]].
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Any",
    "org.wartremover.warts.AsInstanceOf",
    "org.wartremover.warts.Throw",
  ),
)
private[execution] object RunAggregate:

  def run(
      op: PhysicalOp,
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Columns = op match
    case PhysicalOp.Agg(
          PhysicalOp.Exchange(child),
          AggForm.HashAggregate(_),
          AggKind.ReduceByKey(fn),
        ) =>
      val reduceFunc = fn.asInstanceOf[(Any, Any) => Any]
      KindTable.reduceArm(child, reduceFunc) match
        case KindTable.Arm.IntLongReduce =>
          IntLongReduce.columns(
            child,
            reduceFunc,
            selectedPartition,
            preserveAbsence,
            ordinals,
          )
        case KindTable.Arm.IntHashAggregate =>
          RunKeyedReduce.intByKey(
            child,
            reduceFunc,
            selectedPartition,
            preserveAbsence,
            ordinals,
          )
    case PhysicalOp.Agg(
          PhysicalOp.Exchange(child),
          AggForm.LongHashAggregate,
          AggKind.ReduceByKey(fn),
        ) =>
      val reduceFunc = fn.asInstanceOf[(Any, Any) => Any]
      RunKeyedReduce.longByKey(
        child,
        reduceFunc,
        selectedPartition,
        preserveAbsence,
        ordinals,
      )
    case PhysicalOp.Agg(
          PhysicalOp.Exchange(child),
          AggForm.StringHashAggregate,
          AggKind.ReduceByKey(fn),
        ) =>
      val reduceFunc = fn.asInstanceOf[(Any, Any) => Any]
      RunKeyedReduce.stringByKey(
        child,
        reduceFunc,
        selectedPartition,
        preserveAbsence,
        ordinals,
      )
    case PhysicalOp.Agg(PhysicalOp.Exchange(child), AggForm.GroupByKey, AggKind.GroupByKey) =>
      // Boundary guard: take refuses a group, so a selector never reaches this arm.
      require(selectedPartition.isEmpty, "a partition selector cannot run an aggregate")
      child match
        case _: PhysicalOp.IntLongMapValue =>
          IntLongGroup.columns(child, preserveAbsence, ordinals)
        case _ =>
          RunAggregate.groupColumns(child, selectedPartition, preserveAbsence, ordinals)
    case PhysicalOp.Agg(
          PhysicalOp.TypedJoin(
            PhysicalOp.Exchange(leftOp),
            PhysicalOp.Exchange(rightOp),
            KernelChoice.HashJoin,
            _,
            _,
          ),
          AggForm.CountByKey,
          AggKind.CountByKey,
        ) =>
      // Every hint that lowers to a hash join of two exchanges runs here.
      // The sides are already exchanged. There is no user project, so the count is the join key.
      require(selectedPartition.isEmpty, "a partition selector cannot run an aggregate")
      JoinCountByKey.columns(leftOp, rightOp, preserveAbsence, ordinals)
    case PhysicalOp.Agg(PhysicalOp.Exchange(child), AggForm.CountByKey, AggKind.CountByKey) =>
      KindTable.countArm(child) match
        case KindTable.CountArm.IntLong =>
          IntLongCount.columns(
            child,
            selectedPartition,
            preserveAbsence,
            ordinals,
          )
        case KindTable.CountArm.IntPairs | KindTable.CountArm.LongPairs |
            KindTable.CountArm.StringPairs =>
          RunCount.columns(child, selectedPartition, preserveAbsence, ordinals)
    case op if CountSumColumns.accepts(op) =>
      CountSumColumns.dispatch(op, selectedPartition, preserveAbsence, ordinals)
    case op if ExtremumColumns.accepts(op) =>
      ExtremumColumns.dispatch(op, selectedPartition, preserveAbsence, ordinals)
    case PhysicalOp.Agg(
          PhysicalOp.Exchange(child),
          AggForm.IntLongHashAggregate,
          AggKind.ReduceByKey(fn),
        ) =>
      val reduceFunc = fn.asInstanceOf[(Any, Any) => Any]
      IntLongBinColumns.columns(
        child,
        reduceFunc,
        selectedPartition,
        preserveAbsence,
        ordinals,
      )
    case _ =>
      throw new IllegalStateException(
        s"no interpreter arm for ${op.shape}",
      )

  /**
   * Int, long, and string `groupByKey`.
   *
   * A key, value, or row filter on an int pair, a long pair, or a string pair scatters survivor
   * ids, including a stack of one. Long-pair `groupByKey` does not read that index, so a whole-row
   * filter and a key or value filter both still reach the dense exchange. A null value on a
   * present key stays in the group. Spill still refuses that null before a file is opened. The
   * `None` path is the only one that interprets a child that did not publish a
   * [[com.ewoodbury.scarlet.columnar.Selected]].
   */

  def groupColumns(
      child: PhysicalOp,
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Columns =
    val width = PhysicalPlanner.shuffleWidth
    val workers = PhysicalPlanner.parallelism
    KindTable.requirePair(child, "groupByKey") match
      case KindTable.PairArm.IntPairs =>
        FilterChain.selected(
          child,
          selectedPartition,
          preserveAbsence,
          ordinals,
        ) match
          case Some(parts) =>
            Columns.GroupedInts(GroupByKey.int32Selected(parts, width, workers))
          case None =>
            val pairs = RunNarrow.pairsOf(
              RunColumns.interpretAt(
                child,
                selectedPartition,
                preserveAbsence,
                ordinals,
              ),
            )
            Columns.GroupedInts(GroupByKey.int32(pairs, width, workers))
      case KindTable.PairArm.StringPairs =>
        FilterChain.selected(
          child,
          selectedPartition,
          preserveAbsence,
          ordinals,
        ) match
          case Some(parts) =>
            Columns.GroupedStrings(GroupByKey.stringsSelected(parts, width, workers))
          case None =>
            val input = RunColumns.interpretAt(
              child,
              selectedPartition,
              preserveAbsence,
              ordinals,
            )
            val batches = StringPairWalk.batches(input)
            Columns.GroupedStrings(GroupByKey.strings(batches, width, workers))
      case KindTable.PairArm.LongPairs =>
        val input = RunColumns.interpretAt(
          child,
          selectedPartition,
          preserveAbsence,
          ordinals,
        )
        Columns.GroupedLongs(
          GroupByKey.int64(RunNarrow.longPairsOf(input), width, workers),
        )

  /**
   * Int, long, and string `keys` of `groupByKey`.
   *
   * A key, value, or row filter scatters survivor ids, including a stack of one, and only the key
   * column is kept. The dense path reads the key column of the child. Neither path calls
   * [[com.ewoodbury.scarlet.columnar.GroupByKey]] or [[RunCount]], so no value list is built.
   */

  def groupKeyColumns(
      child: PhysicalOp,
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Columns =
    val width = PhysicalPlanner.shuffleWidth
    val workers = PhysicalPlanner.parallelism
    FilterChain.selected(
      child,
      selectedPartition,
      preserveAbsence,
      ordinals,
    ) match
      case Some(parts) => selectedColumns(child, parts, width, workers)
      case None =>
        denseColumns(child, selectedPartition, preserveAbsence, ordinals, width, workers)

  private def selectedColumns(
      child: PhysicalOp,
      parts: Vector[Selected],
      width: Int,
      workers: Int,
  ): Columns = arm(child) match
    case KindTable.PairArm.IntPairs =>
      Columns.Ints(GroupByKeyKeys.int32Selected(parts, width, workers))
    case KindTable.PairArm.LongPairs =>
      Columns.Longs(GroupByKeyKeys.int64Selected(parts, width, workers))
    case KindTable.PairArm.StringPairs =>
      Columns.Strings(GroupByKeyKeys.stringsSelected(parts, width, workers))

  private def denseColumns(
      child: PhysicalOp,
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
      width: Int,
      workers: Int,
  ): Columns =
    val input = RunColumns.interpretAt(
      child,
      selectedPartition,
      preserveAbsence,
      ordinals,
    )
    arm(child) match
      case KindTable.PairArm.IntPairs =>
        Columns.Ints(
          GroupByKeyKeys.int32(RunNarrow.pairsOf(input), width, workers),
        )
      case KindTable.PairArm.LongPairs =>
        Columns.Longs(
          GroupByKeyKeys.int64(RunNarrow.longPairsOf(input), width, workers),
        )
      case KindTable.PairArm.StringPairs =>
        Columns.Strings(
          GroupByKeyKeys.strings(StringPairWalk.batches(input), width, workers),
        )

  /** Pair family. A layout that is not an int, long, or string pair fails the action. */
  private def arm(child: PhysicalOp): KindTable.PairArm =
    KindTable
      .pairArm(child)
      .getOrElse(
        throw new IllegalArgumentException(
          s"groupByKey keys expects int, long, or string pairs, found ${child.shape}",
        ),
      )

  /**
   * Int `countSumByKey`.
   *
   * An owned int-pair scan, including a stack of int key and value slots and a scan with no
   * filter, is summed from those arrays. The predicates run inside the scan. The arrays are
   * aliased and not copied, and no survivor index is built. One [[Plan.MapIntKeyOp]] over that
   * source is summed the same way: the function runs once on each present survivor and is not
   * inspected, and the pair batch is not published. A null key is not passed in. Encoded morsels
   * under that one map, including a null value, observe into the same table. One
   * [[Plan.FilterKeysOp]] or [[Plan.FilterValuesOp]] directly above that map applies the slot
   * after the key function and still does not publish. A null input key is not passed to the
   * function or to a key predicate. A value predicate still sees that row. A null mapped key is
   * dropped. A null value that the slot keeps is counted and not added. A second map under the key
   * map stays on the published path. One pair [[Plan.MapOp]] whose filters are int slots, or
   * absent, is summed from that project's input morsels. The interpreter's adapter runs on every
   * row, including a null key and a null value, and is not inspected. A null projected key is
   * dropped. A null projected value is counted and not added. The pair batch is not published, and
   * [[CountSum.byKey]] is not called. One [[Plan.FilterKeysOp]] or [[Plan.FilterValuesOp]]
   * directly above that project applies the slot to the projected pair and still does not publish.
   * A key predicate is not called on a null projected key. A value predicate is not called on a
   * null projected value. A key slot that keeps a present key counts a null value and does not add
   * it. A second slot, a whole-row filter, a second map, and a long or string slot stay on the
   * published path. A whole-row step, a non-int slot, a boxed row the encoder throws on, and any
   * other pair child are interpreted, then aggregated. That path partial-aggregates survivor ids,
   * including a stack of one, and [[CountSum.byKey]] sees the published pairs. A null key is
   * dropped. A null value is counted and not added. The exchange sees dense partials of
   * `(key, count, sum)`.
   */

  def countSumColumns(
      child: PhysicalOp,
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Columns =
    require(selectedPartition.isEmpty, "a partition selector cannot run an aggregate")
    val in = KeyedIn.at(child, selectedPartition, preserveAbsence, ordinals)
    import in.{batchSize, width, workers}
    child.kind match
      case PhysicalOp.Kind.Pairs =>
        val aggregated = foldedProjected(in)
          .orElse(foldedAbove(in))
          .orElse(foldedMappedAbove(in))
          .orElse(foldedMapped(in))
          .orElse(folded(child, ordinals, width, workers, batchSize)) match
          case Some(summed) => summed
          case None =>
            in.select match
              case Some(parts) => CountSum.byKeySelected(parts, width, workers, batchSize)
              case None =>
                CountSum.byKey(
                  pairsOf(
                    in.interpret,
                  ),
                  width,
                  workers,
                  batchSize,
                )
        Columns.CountSums(aggregated)
      case other =>
        throw new IllegalStateException(
          s"countSumByKey column is $other, expected int pairs",
        )

  /**
   * One pair [[Plan.MapOp]]. The input of the project is interpreted, then each morsel is summed
   * through [[IntPairProject.visitCountSums]]. `None` when a second map sits under the filters, or
   * when a step is not an int slot, including a whole-row predicate. A null key and a null value
   * are passed to the adapter. A null projected key is dropped. A null projected value is counted
   * and not added. [[CountSum.byKey]] is not called. The function is not inspected.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Any"))
  private def foldedProjected(in: KeyedIn): Option[Vector[ColumnBatch]] =
    import in.*
    child match
      case PhysicalOp.Project(under, fn) =>
        val underOp = PredicatePlan.childOf(under)
        if (KeyedPeel.pastMap(underOp)) then None
        else
          slotSteps(under, ordinals) match
            case None => None
            case Some(steps) =>
              val adapted = IntPairProject.adapt(fn)
              ownedPairs(under) match
                case Some(parts) =>
                  Some(
                    CountSum.byKeyOwnedProjected(
                      parts,
                      steps,
                      adapted,
                      width,
                      workers,
                      batchSize,
                    ),
                  )
                case None =>
                  val columns =
                    KeyedPeel.nullPairs("countSumByKey")(
                      interpretAt(under, selectedPartition, preserveAbsence, ordinals),
                    )
                  columns match
                    case Columns.Pairs(batches) =>
                      Some(
                        ProjectedPairCountSum.sum(batches, adapted, width, workers, batchSize),
                      )
                    case _ =>
                      throw new IllegalStateException(
                        "pair project count-sum expected int pairs",
                      )
      case _ => None

  /**
   * One key or value slot directly above one int-pair project. The project's input is summed, then
   * the slot sees the projected pair. `None` when a second map sits under the project, when the
   * step is not one int key or value, or when a filter under the project is not an int slot. A
   * null key and a null value are passed to the adapter. A null projected key is dropped and the
   * key predicate is not called. A null projected value is counted and not added when a key slot
   * keeps the row, and a value predicate is not called on it. [[CountSum.byKey]] is not called.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Any"))
  private def foldedAbove(in: KeyedIn): Option[Vector[ColumnBatch]] =
    import in.*
    val matched = KeyedPeel.underSlot(child).collect {
      case PhysicalOp.Project(under, fn) if KeyedPeel.intPairs(child) =>
        (under, fn)
    }
    matched.flatMap { (under, fn) =>
      if (KeyedPeel.deeperMap(under)) then None
      else
        KeyedPeel.oneIntSlot(child).flatMap { step =>
          slotSteps(under, ordinals).map { steps =>
            val adapted = IntPairProject.adapt(fn)
            ownedPairs(under) match
              case Some(parts) =>
                CountSum.byKeyOwnedAbove(
                  parts,
                  steps,
                  adapted,
                  step,
                  width,
                  workers,
                  batchSize,
                )
              case None =>
                val columns =
                  KeyedPeel.nullPairs("countSumByKey")(
                    interpretAt(under, selectedPartition, preserveAbsence, ordinals),
                  )
                columns match
                  case Columns.Pairs(batches) =>
                    ProjectedAboveCountSum.sum(batches, adapted, step, width, workers, batchSize)
                  case _ =>
                    throw new IllegalStateException(
                      "pair project count-sum expected int pairs",
                    )
          }
        }
    }

  /**
   * One key or value slot directly above one [[Plan.MapIntKeyOp]]. The map's input is summed, then
   * the slot sees the mapped key or the original value. `None` when a second map sits under the
   * key map, when the step is not one int key or value, or when a filter under the map is not an
   * int slot. A null input key is not passed to the witness or to a key predicate. A value
   * predicate still sees that row. A null mapped key is dropped. A null value that the slot keeps
   * is counted and not added. [[CountSum.byKey]] is not called. [[MapIntKey.columns]] is not
   * called.
   */
  private def foldedMappedAbove(in: KeyedIn): Option[Vector[ColumnBatch]] =
    import in.*
    val matched = KeyedPeel.underSlot(child).collect {
      case PhysicalOp.MapKey(mapped, fn) if KeyedPeel.intPairs(child) =>
        (mapped, fn)
    }
    matched.flatMap { (mapped, fn) =>
      val underOp = PredicatePlan.childOf(mapped)
      if (KeyedPeel.pastMap(underOp)) then None
      else
        KeyedPeel.oneIntSlot(child).flatMap { step =>
          slotSteps(mapped, ordinals).flatMap { steps =>
            ownedPairs(underOp) match
              case Some(parts) =>
                Some(
                  CountSum.byKeyOwnedMappedAbove(
                    parts,
                    steps,
                    fn,
                    step,
                    width,
                    workers,
                    batchSize,
                  ),
                )
              case None =>
                encoded(underOp, selectedPartition, preserveAbsence, ordinals).map { batches =>
                  CountSum.byKeyMappedAbove(
                    batches,
                    steps,
                    fn,
                    step,
                    width,
                    workers,
                    batchSize,
                  )
                }
          }
        }
    }

  /**
   * One [[Plan.MapIntKeyOp]] over an int-slot stack, or over a scan with no filter. The filters
   * stay on the source. Owned arrays alias the scan. Anything else is encoded and scanned per
   * morsel. `None` when a second map sits under the filters, or when a step is not an int slot.
   * [[CountSum.byKey]] is not called.
   */
  private def foldedMapped(in: KeyedIn): Option[Vector[ColumnBatch]] =
    import in.*
    child match
      case PhysicalOp.MapKey(mapped, fn) =>
        val underOp = PredicatePlan.childOf(mapped)
        if (KeyedPeel.pastMap(underOp)) then None
        else
          slotSteps(mapped, ordinals).flatMap { steps =>
            ownedPairs(underOp) match
              case Some(parts) =>
                Some(CountSum.byKeyOwnedMapped(parts, steps, fn, width, workers, batchSize))
              case None =>
                encoded(underOp, selectedPartition, preserveAbsence, ordinals).map { batches =>
                  CountSum.byKeyMapped(batches, steps, fn, width, workers, batchSize)
                }
          }
      case _ => None

  /**
   * Owned arrays under an int slot stack, or under a scan with no filter. `None` leaves the
   * survivor index in place. A whole-row step, a non-pair atom, and a boxed partition are `None`.
   */
  private def folded(
      child: PhysicalOp,
      ordinals: Set[Int],
      width: Int,
      workers: Int,
      batchSize: Int,
  ): Option[Vector[ColumnBatch]] =
    ownedPairs(child).flatMap { parts =>
      slotSteps(child, ordinals).map { steps =>
        CountSum.byKeyOwned(parts, steps, width, workers, batchSize)
      }
    }

  /** Fully present int pairs. Anything else, including one boxed partition, stays on encode. */
  private def ownedPairs(
      op: PhysicalOp,
  ): Option[Vector[(Array[Int], Array[Int])]] =
    val under = PredicatePlan.childOf(op)
    under match
      case PhysicalOp.Scan(PhysicalOp.Kind.Pairs, partitions) =>
        partitions.foldLeft(Option(Vector.empty[(Array[Int], Array[Int])])) { (acc, partition) =>
          (acc, partition.data) match
            case (Some(built), pairs: IntPairArrays) =>
              Some(built :+ ((pairs.keys, pairs.values)))
            case _ => None
        }
      case _ => None

  /**
   * Int key and value slots in source order. `Some(Nil)` is a scan with no filter. `None` when a
   * step is not an int slot, including a whole-row predicate.
   */
  private def slotSteps(
      child: PhysicalOp,
      ordinals: Set[Int],
  ): Option[List[Selection.Step]] =
    PredicatePlan.compile(child) match
      case None => Some(Nil)
      case Some(compiled) =>
        PredicatePlan.selectionSteps(PredicatePlan.encoded(compiled, ordinals)) match
          case Some(steps) if steps.nonEmpty && admits(steps) => Some(steps.toList)
          case _ => None

  /**
   * Source morsels under the map. A sorted batch with a null key stays on the interpreted path:
   * the pair kernel would drop a row the row path keeps.
   */
  private def encoded(
      op: PhysicalOp,
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Option[Vector[ColumnBatch]] =
    try
      interpretAt(op, selectedPartition, preserveAbsence, ordinals) match
        case Columns.Pairs(batches) =>
          if (KeyedPeel.sortDropsNullKey(op, batches)) then None else Some(batches)
        case _ => None
    catch case _: NullPointerException => None

  private def admits(steps: Vector[Selection.Step]): Boolean =
    steps.forall {
      case Selection.Step.Int32(column, _) => column == 0 || column == 1
      case Selection.Step.Int64(_, _) | Selection.Step.Float64(_, _) | Selection.Step.Bool(_, _) |
          Selection.Step.Utf8(_, _) | Selection.Step.IntPair(_) | Selection.Step.LongPair(_) |
          Selection.Step.StringPair(_) | Selection.Step.IntTriple(_, _) =>
        false
    }
