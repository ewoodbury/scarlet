package com.ewoodbury.scarlet.execution

import scala.annotation.tailrec

import com.ewoodbury.scarlet.columnar.*
import com.ewoodbury.scarlet.core.Plan

import ColumnarInterpreter.Columns
import PredicatePlan.{Atom, Compiled}

/**
 * Peels a stack of consecutive unfused filters.
 *
 * [[PredicatePlan.compile]] casts every predicate before a kernel runs, and stops at a map. The
 * child is interpreted first, so a later mistyped predicate still does not run the earlier ones.
 * [[run]] chains [[PredicatePlan.applyAtom]], one kernel per filter. A pair, triple, or long-pair
 * stack of two or more atoms is the exception: it compacts through
 * [[PredicatePlan.selectionSteps]] in one pass. [[ColumnKernel.filterInt64]] sizes the other long
 * column to the parent batch, and a morsel shares that batch, so two chained long-pair kernels
 * would allocate a full partition per morsel. [[Selection]] sizes the gather to the morsel width.
 * An int, long, float, string, or boolean stack always chains, including a lone filter. A lone
 * long-pair filter, including one [[LongPairKernel]] row filter, still chains. [[selected]] keeps
 * that filter's survivor index, including a stack of one, and does not compact. A whole-row triple
 * filter chains too: it is not a slot atom, so it does not compact through [[Selection]]. A string
 * key or value stays in [[StringPairWalk]]. A whole-row string stack is one selection pass there.
 * Long triples and outer batches still refuse. A map or a pipeline is not a filter and stops the
 * peel.
 *
 * [[PredicatePlan.applyAtom]] does not take the compiled stack. Encoders, including the
 * absence-preserving copy under an outer join, do not run the predicate.
 *
 * [[selected]] keeps the survivor index for an int-pair, long-pair, int-triple, or string-pair
 * stack, including a stack of one. A long-pair row filter and a whole-row string filter are in
 * that index. [[compact]] still serves [[run]].
 */
@SuppressWarnings(Array("org.wartremover.warts.Throw"))
private[execution] object FilterChain:

  def accepts(plan: Plan[_], op: PhysicalOp): Boolean =
    (op.kind ne PhysicalOp.Kind.StringPairs) && PredicatePlan.accepts(plan, op)

  def run(
      plan: Plan[_],
      op: PhysicalOp,
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Columns =
    if (IntLongParents.widened(op)) then
      IntLongParents.filter(plan, op, selectedPartition, preserveAbsence, ordinals)
    else runCompiled(plan, op, selectedPartition, preserveAbsence, ordinals)

  private def runCompiled(
      plan: Plan[_],
      op: PhysicalOp,
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Columns =
    val (source, child) = PredicatePlan.childOf(plan, op)
    val columns = ColumnarInterpreter.interpretAt(
      source,
      child,
      selectedPartition,
      preserveAbsence,
      ordinals,
    )
    // A sorted batch with a clear key bit must not reach the pair-row kernel, which drops that
    // row. Plan admission already requires a fully present key. This is the runtime guarantee,
    // and it does not change the kernel.
    refuseNullSortKey(child, columns)
    columns match
      case Columns.LongCounts(_) | Columns.CountSums(_) | Columns.LongCountSums(_) |
          Columns.StringCountSums(_) | Columns.LongTriples(_) | Columns.StringTriples(_) |
          Columns.GroupedInts(_) | Columns.GroupedStrings(_) | Columns.GroupedLongs(_) |
          Columns.GroupedIntLongs(_) =>
        PredicatePlan.unsupported(opening(plan, op))
      // An outer batch is a triple with an absent side. This must stay an IllegalStateException:
      // the planner catches only ColumnarFallback as a row-path fallback, and a CCE or ISE is not
      // one of those declines. The row path would unbox the absent side and throw a null pointer.
      case Columns.Outer(_, _) =>
        throw new IllegalStateException(PredicatePlan.outerMessage)
      case Columns.Ints(_) | Columns.Longs(_) | Columns.Floats(_) | Columns.Strings(_) |
          Columns.Bools(_) | Columns.Pairs(_) | Columns.LongPairs(_) | Columns.Triples(_) |
          Columns.StringPairs(_) =>
        val compiled = PredicatePlan.compile(plan, op).getOrElse(missing)
        applyCompiled(presentSlotStack(columns, compiled), compiled, ordinals)

  /**
   * Survivor ids for an int-pair, long-pair, int-triple, or string-pair stack, including one
   * filter. A long-pair row filter and a whole-row string filter are defined, including a stack of
   * one. Every other kind returns `None` and is not interpreted. A `Some` interprets the source
   * under the stack once. Each batch gets one [[Selected]]: morsels append absolute ids into
   * `rows`, in morsel order, and nothing is concatenated or compacted. Long pairs use the int rule
   * and do not rewrite ordinals: a long-pair root already carries both columns. A whole-row step
   * reads both columns and is not moved to ordinal 0.
   */
  def selected(
      plan: Plan[_],
      op: PhysicalOp,
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Option[Vector[Selected]] =
    // A slot filter above a key map keeps a null the index decoder rejects. Collect interprets
    // the map, writes both columns, and decodes with [[MapIntKey.keepsNull]]. A slot filter
    // above a string-pair project publishes both columns when the caller interprets it.
    // `countByKey` of one such slot is handled before this decline. The index would hash the
    // project output instead of those batches, so a count that reaches here uses
    // [[StringHashCount.byKey]]. An int-pair project under a value sort is the same decline:
    // the index would name scan rows under the project. Interpret publishes the projected pairs,
    // and [[com.ewoodbury.scarlet.columnar.IntTopN]] orders those batches. A null value orders as
    // zero and stays null. One key or value filter immediately above that project is not this
    // decline. The child under the slot is the project, so the index names those projected
    // rows, and [[com.ewoodbury.scarlet.columnar.IntTopN]] orders them. A second slot is not
    // that filter.
    // One [[PhysicalOp.MapKey]] on a scan or filter stack, and one key or value filter
    // immediately above that map, decline here. [[MapIntKey.inTree]] is that map. A stack of
    // two or more key or value slots above the same map is not the decline: [[selectIndexed]]
    // names the mapped rows. Interpret publishes the one-map pairs.
    // Two or more key or value slots above one string [[PhysicalOp.MapValue]] are the same
    // exception to [[StringPairSlot.filterCoversProject]]. [[selectIndexed]] names those mapped
    // rows. One slot above that map, and a filter over the project with no such stack, stay
    // declined and use [[com.ewoodbury.scarlet.columnar.StringHashCount.byKey]] or
    // [[com.ewoodbury.scarlet.columnar.StringHashReduce.byKey]].
    // [[com.ewoodbury.scarlet.columnar.IntTopN]] orders a value sort.
    // [[com.ewoodbury.scarlet.columnar.RankSplit]] orders a key sort. A null input key stays null
    // and is not passed to the function. One int
    // `mapValues` on a scan or a filter stack is the same decline: the index would name scan rows
    // under the map. Interpret publishes the mapped pairs. A null value stays null, is not passed
    // to `mapValues`, and orders as zero. A slot above that project or that map is not
    // [[SortLowering.pairProjectOnScan]] or [[SortLowering.pairMapValueOnScan]].
    // An int-long filter is not an int-pair index. Collect decodes the widened batches.
    if (IntLongParents.widened(op) || declinesIndexed(op)) then None
    else selectIndexed(plan, op, selectedPartition, preserveAbsence, ordinals)

  /**
   * One [[PhysicalOp.MapKey]], or one key or value slot directly above it, plus the string and
   * pair-project declines. A stack of two or more key or value slots whose child is that map is
   * not a decline: [[selectIndexed]] compiles those slots against the mapped pairs.
   * [[MapIntKey.inTree]] stays true for the map itself. Two or more slots above one string
   * [[PhysicalOp.MapValue]] are the same exception. One slot, and a filter over the project with
   * no such stack, stay declined.
   */
  private def declinesIndexed(op: PhysicalOp): Boolean =
    mapKeyDecline(op) || stringProjectDecline(op) ||
      SortLowering.pairProjectOnScan(op) || SortLowering.pairMapValueOnScan(op)

  /** [[MapIntKey.inTree]] except a stack of two or more slots above one map. */
  private def mapKeyDecline(op: PhysicalOp): Boolean =
    MapIntKey.inTree(op) && !twoSlotsAboveMap(op, 0)

  /**
   * A filter over a string-pair project, except two or more key or value slots above one
   * [[PhysicalOp.MapValue]]. That stack is [[selectIndexed]].
   */
  private def stringProjectDecline(op: PhysicalOp): Boolean =
    StringPairSlot.filterCoversProject(op) && !twoSlotsAboveMapValue(op, 0)

  /** True when `depth` key or value slots sit on one [[PhysicalOp.MapKey]]. */
  @tailrec
  private def twoSlotsAboveMap(op: PhysicalOp, depth: Int): Boolean =
    op match
      case PhysicalOp.Filter(child, PhysicalOp.Slot.Key, _) =>
        twoSlotsAboveMap(child, depth + 1)
      case PhysicalOp.Filter(child, PhysicalOp.Slot.Value, _) =>
        twoSlotsAboveMap(child, depth + 1)
      case _: PhysicalOp.MapKey =>
        depth >= 2
      case _ =>
        false

  /**
   * Two or more key or value slots above one [[PhysicalOp.MapValue]]. A row slot, a project, and
   * one slot are false. [[selectIndexed]] compiles this stack. The long reduce fold leaves it for
   * [[com.ewoodbury.scarlet.columnar.LongHashReduce.byKeySelected]].
   */
  private[execution] def twoOrMoreSlotsAboveMapValue(op: PhysicalOp): Boolean =
    twoSlotsAboveMapValue(op, 0)

  /** True when `depth` key or value slots sit on one [[PhysicalOp.MapValue]]. */
  @tailrec
  private def twoSlotsAboveMapValue(op: PhysicalOp, depth: Int): Boolean =
    op match
      case PhysicalOp.Filter(child, PhysicalOp.Slot.Key, _) =>
        twoSlotsAboveMapValue(child, depth + 1)
      case PhysicalOp.Filter(child, PhysicalOp.Slot.Value, _) =>
        twoSlotsAboveMapValue(child, depth + 1)
      case _: PhysicalOp.MapValue =>
        depth >= 2
      case _ =>
        false

  private def selectIndexed(
      plan: Plan[_],
      op: PhysicalOp,
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Option[Vector[Selected]] =
    op.kind match
      case PhysicalOp.Kind.Pairs | PhysicalOp.Kind.LongPairs | PhysicalOp.Kind.Triples |
          PhysicalOp.Kind.StringPairs =>
        PredicatePlan.compile(plan, op) match
          case Some(compiled) if PredicatePlan.selectionSteps(compiled).nonEmpty =>
            val steps =
              PredicatePlan
                .selectionSteps(PredicatePlan.encoded(compiled, ordinals))
                .getOrElse(
                  missing,
                )
            val (source, child) = PredicatePlan.childOf(plan, op)
            val columns = ColumnarInterpreter.interpretAt(
              source,
              child,
              selectedPartition,
              preserveAbsence,
              ordinals,
            )
            // An outer batch is a triple with an absent side. A selection cannot represent that
            // absence. Return `None`; the dense path re-runs the source and throws the same
            // `IllegalStateException` it always did. Matching the interpreted child catches an
            // outer join under any wrapper, not just at the top of the stack.
            columns match
              case Columns.Outer(_, _) => None
              case _ =>
                val batches = kindBatches(op.kind, columns)
                refuseNullSortKey(child, columns)
                // A pure slot stack rejects a clear bit. Publish the stored 0 before that kernel.
                // A whole-row step is not in `steps`, so this does not run for one.
                val ready =
                  if (steps.exists(tripleSlot)) then batches.map(ColumnBatches.presentStoredZeros)
                  else batches
                Some(selectBatches(ready, steps))
          case _ => None
      case _ => None

  /** One kernel per filter. The intermediate column is the survivor set the next kernel reads. */
  private def applyCompiled(columns: Columns, compiled: Compiled, ordinals: Set[Int]): Columns =
    columns match
      case Columns.Pairs(_) if compiled.atoms.length > 1 =>
        Columns.Pairs(compact(ColumnarInterpreter.pairsOf(columns), compiled, ordinals))
      case Columns.Triples(_) if compiled.atoms.length > 1 =>
        // A whole-row atom is not a slot atom. Two of them chain. Slot atoms still compact once.
        PredicatePlan.selectionSteps(compiled) match
          case Some(_) =>
            Columns.Triples(compact(ColumnarInterpreter.triplesOf(columns), compiled, ordinals))
          case None =>
            chain(columns, compiled.atoms)
      case Columns.LongPairs(_) if compiled.atoms.length > 1 =>
        // Key, value, and row atoms are selection steps. A non-long atom chains.
        PredicatePlan.selectionSteps(compiled) match
          case Some(_) =>
            Columns.LongPairs(
              compact(ColumnarInterpreter.longPairsOf(columns), compiled, ordinals),
            )
          case None =>
            chain(columns, compiled.atoms)
      case _ =>
        chain(columns, compiled.atoms)

  private def chain(columns: Columns, atoms: Vector[Atom]): Columns =
    atoms.foldLeft(columns) { (current, atom) =>
      val filtered = ColumnarInterpreter.onEachMorsel(inputs(current)) { morsel =>
        PredicatePlan.applyAtom(morsel.batch, morsel.start, morsel.length, atom)
      }
      copy(current, filtered)
    }

  private def compact(
      parts: Vector[ColumnBatch],
      compiled: Compiled,
      ordinals: Set[Int],
  ): Vector[ColumnBatch] =
    val steps =
      PredicatePlan.selectionSteps(PredicatePlan.encoded(compiled, ordinals)).getOrElse(missing)
    ColumnarInterpreter.onEachMorsel(parts) { morsel =>
      Selection(morsel.batch, morsel.start, morsel.length, steps)
    }

  private def kindBatches(kind: PhysicalOp.Kind, columns: Columns): Vector[ColumnBatch] =
    kind match
      case PhysicalOp.Kind.Pairs => ColumnarInterpreter.pairsOf(columns)
      case PhysicalOp.Kind.LongPairs => ColumnarInterpreter.longPairsOf(columns)
      case PhysicalOp.Kind.Triples => ColumnarInterpreter.triplesOf(columns)
      case PhysicalOp.Kind.StringPairs => StringPairWalk.batches(columns)
      case _ => missing

  /**
   * One index per input batch. Morsels of that batch run in parallel, then their absolute ids are
   * appended in morsel order. The id array is the batch length. `count` is the survivor total.
   */
  private def selectBatches(
      parts: Vector[ColumnBatch],
      steps: Vector[Selection.Step],
  ): Vector[Selected] =
    val cuts = parts.map(part => Morsels.of(part, ColumnarPlanner.batchSize))
    val flat = MorselScheduler.map(cuts.flatten, ColumnarPlanner.parallelism) { (_, morsel) =>
      Selection.applySelected(morsel.batch, morsel.start, morsel.length, steps)
    }
    val consumed = (flat, Vector.empty[Vector[Selected]])
    val (rest, groups) = cuts.foldLeft(consumed) { (state, morsels) =>
      val (remaining, acc) = state
      val (group, tail) = remaining.splitAt(morsels.length)
      (tail, acc :+ group)
    }
    require(rest.isEmpty, "selection morsels did not cover the batches")
    parts.zip(groups).map { (batch, morsels) =>
      assemble(batch, morsels)
    }

  private def assemble(batch: ColumnBatch, morsels: Vector[Selected]): Selected =
    val rows = new Array[Int](batch.length)
    val total = morsels.foldLeft(0) { (written, morsel) =>
      require(
        written + morsel.count <= rows.length,
        s"selection morsels exceed capacity ${rows.length}",
      )
      System.arraycopy(morsel.rows, 0, rows, written, morsel.count)
      written + morsel.count
    }
    Selected(batch, rows, total)

  private def inputs(columns: Columns): Vector[ColumnBatch] = columns match
    case Columns.Pairs(_) => ColumnarInterpreter.pairsOf(columns)
    case Columns.LongPairs(_) => ColumnarInterpreter.longPairsOf(columns)
    case Columns.Triples(_) => ColumnarInterpreter.triplesOf(columns)
    case Columns.Ints(_) | Columns.Longs(_) | Columns.Floats(_) | Columns.Strings(_) |
        Columns.Bools(_) | Columns.StringPairs(_) =>
      ColumnarInterpreter.batchesOf(columns)
    case Columns.LongCounts(_) | Columns.CountSums(_) | Columns.LongCountSums(_) |
        Columns.StringCountSums(_) | Columns.LongTriples(_) | Columns.StringTriples(_) |
        Columns.Outer(_, _) | Columns.GroupedInts(_) | Columns.GroupedStrings(_) |
        Columns.GroupedLongs(_) | Columns.GroupedIntLongs(_) =>
      missing

  private def copy(columns: Columns, parts: Vector[ColumnBatch]): Columns = columns match
    case Columns.Ints(_) => Columns.Ints(parts)
    case Columns.Longs(_) => Columns.Longs(parts)
    case Columns.Floats(_) => Columns.Floats(parts)
    case Columns.Strings(_) => Columns.Strings(parts)
    case Columns.Bools(_) => Columns.Bools(parts)
    case Columns.Pairs(_) => Columns.Pairs(parts)
    case Columns.LongPairs(_) => Columns.LongPairs(parts)
    case Columns.Triples(_) => Columns.Triples(parts)
    case Columns.StringPairs(_) => Columns.StringPairs(parts)
    case Columns.LongCounts(_) | Columns.CountSums(_) | Columns.LongCountSums(_) |
        Columns.StringCountSums(_) | Columns.LongTriples(_) | Columns.StringTriples(_) |
        Columns.Outer(_, _) | Columns.GroupedInts(_) | Columns.GroupedStrings(_) |
        Columns.GroupedLongs(_) | Columns.GroupedIntLongs(_) =>
      missing

  /**
   * A pure triple-slot stack rejects a clear bit, so the stored `0` is published first. A stack
   * that contains a whole-row step has no selection steps and is left alone: that step drops the
   * null row. A slot atom later in the chain publishes zeros for itself.
   */
  private def presentSlotStack(columns: Columns, compiled: Compiled): Columns =
    val slots = PredicatePlan.selectionSteps(compiled).exists(_.exists(tripleSlot))
    if (!slots) then columns
    else
      columns match
        case Columns.Triples(parts) => Columns.Triples(parts.map(ColumnBatches.presentStoredZeros))
        case other => other

  private def tripleSlot(step: Selection.Step): Boolean = step match
    case Selection.Step.IntTriple(_, _) => true
    case Selection.Step.Int32(_, _) | Selection.Step.Int64(_, _) | Selection.Step.Float64(_, _) |
        Selection.Step.Bool(_, _) | Selection.Step.Utf8(_, _) | Selection.Step.IntPair(_) |
        Selection.Step.LongPair(_) | Selection.Step.StringPair(_) =>
      false

  /**
   * The pair-row kernel drops a clear key bit and does not call the predicate. The row path keeps
   * that row. [[ColumnarPlanner]] admits one filter over an int, long, or string key sort only
   * when the key column is fully present. A sorted batch that still arrives with a clear key bit
   * falls back here, before that kernel, so the result is not short. [[StringPairWalk]] calls this
   * on its interpret path. The message names the sort.
   */
  private[execution] def refuseNullSortKey(child: PhysicalOp, columns: Columns): Unit =
    val refused = (child, columns) match
      case (PhysicalOp.Sort(_, SortForm.SortByIntKey), Columns.Pairs(batches))
          if batches.exists(nullKey) =>
        Some("filter over sortByIntKey saw a null key the row path keeps")
      case (PhysicalOp.Sort(_, SortForm.SortByLongKey), Columns.LongPairs(batches))
          if batches.exists(nullKey) =>
        Some("filter over sortByLongKey saw a null key the row path keeps")
      case (PhysicalOp.Sort(_, SortForm.SortByStringKey), Columns.StringPairs(batches))
          if batches.exists(nullKey) =>
        Some("filter over sortByStringKey saw a null key the row path keeps")
      case _ => None
    refused match
      case Some(message) => throw new ColumnarFallback(message)
      case None => ()

  /**
   * One bit-word pass, not a row scan: this runs on every filter over a sorted batch. Rows past
   * `length` inside the tail word are masked off, so spare bits are not read as a null key. The
   * key is column 0 for an int pair, a long pair, and a string pair.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def nullKey(batch: ColumnBatch): Boolean =
    batch.columns.headOption match
      case Some(keys) =>
        val live = keys.length
        val words = keys.validity.words
        val fullWords = live >>> 6
        val tail = live & 63
        if words.length < fullWords + (if tail == 0 then 0 else 1) then true
        else
          var index = 0
          var dense = true
          while (index < fullWords) && dense do
            if words(index) != -1L then dense = false
            index += 1
          if dense && tail != 0 then
            val mask = (1L << tail) - 1L
            dense = (words(fullWords) & mask) == mask
          !dense
      case None => true

  private def opening(plan: Plan[_], op: PhysicalOp): PhysicalOp.Slot =
    PredicatePlan.openingSlot(plan, op).getOrElse(missing)

  private def missing: Nothing =
    throw new IllegalStateException("filter stack has no predicate")
