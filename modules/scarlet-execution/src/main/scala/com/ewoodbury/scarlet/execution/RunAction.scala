package com.ewoodbury.scarlet.execution

import java.util.concurrent.atomic.AtomicReference

import scala.annotation.tailrec

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

import PhysicalPlanner.*

/**
 * [[Executor]] run file for the typed actions over a lowered tree: decode, take, count, sum, and
 * grouped sum. [[PhysicalPlanner]] lowers the tree.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Any",
    "org.wartremover.warts.AsInstanceOf",
    "org.wartremover.warts.Throw",
    "org.wartremover.warts.Null",
  ),
)
private[execution] object RunAction:

  /**
   * Decode a tree [[PhysicalPlanner.lower]] would hand to [[tryRun]]. The catch is the row-path
   * fallback. [[ColumnarFallback]] is its named form. Any other failure, including a boolean
   * column in the element pipeline, propagates.
   *
   * A pair, long-pair, triple, or string-pair stack whose selection steps are defined decodes
   * [[FilterChain.selected]], including a stack of one, and does not gather. That call interprets
   * the source under the stack, so this does not interpret the source again. Every other plan
   * decodes [[RunColumns.interpret]]. [[PhysicalOp.GroupedDecode]] decodes the grouped child once
   * and runs the logical function on those rows. The result cast is the same erasure boundary as
   * [[tryRun]]: the decoded partitions have the plan's element type.
   */
  private[execution] def runLowered[A](
      plan: Plan[A],
      op: PhysicalOp,
      query: QueryContext,
  ): Option[Seq[Partition[A]]] =
    try
      val decoded = op match
        case PhysicalOp.Agg(child, AggForm.GroupedDecode, _) =>
          GroupedDecode.partitions(plan, child)
        case group if CountByGroup.decodes(group) =>
          // A typed count over a pair stack decodes the pair columns the bridge publishes, not
          // the wide rows the Columns arm below would publish.
          RunNarrow.decodeLowered(group)
        case group if CountSumByGroup.decodes(group) =>
          // A typed count-sum over a pair stack decodes the count-sum columns the bridge
          // publishes, not the wide rows the Columns arm below would publish.
          RunNarrow.decodeLowered(group)
        case _ if JoinedSum.matches(plan) =>
          // The join sum decodes (key, sum) rows, not the wide (key, count, sum) rows.
          JoinedSum.partitions(op, query)
        case group if ExtremumByGroup.decodes(group) =>
          // A typed min or max over a pair stack decodes the pair columns the bridge publishes,
          // not the wide rows the Columns arm below would publish.
          RunNarrow.decodeLowered(group)
        case _ if op.kind eq PhysicalOp.Kind.Columns => Executor.partitions(op, query)
        case _ => decodeAccepted(op)
      Some(decoded.asInstanceOf[Seq[Partition[A]]])
    catch case _: ColumnarFallback => None

  /** Decode an accepted tree that is not a grouped map. Selection stacks are not gathered. */
  private def decodeAccepted(op: PhysicalOp): Seq[Partition[?]] =
    FilterChain.selected(
      op,
      selectedPartition = None,
      preserveAbsence = false,
      ordinals = ColumnUse.ordinals(op),
    ) match
      case Some(parts) =>
        parts.map { selected =>
          Partition(decodeSelected(selected, selected.count, op))
        }
      case None =>
        RunNarrow.decodeLowered(op)

  private[execution] def takeAccepted(plan: Plan[?], op: PhysicalOp, n: Int): Option[Seq[Any]] =
    op match
      case PhysicalOp.Sort(_, SortForm.SortByIntKey) | PhysicalOp.Sort(_, SortForm.SortByLongKey) |
          PhysicalOp.Sort(_, SortForm.SortByStringKey) |
          PhysicalOp.Sort(_, SortForm.SortByLongValueDesc) |
          PhysicalOp.Sort(_, SortForm.SortByStringValueDesc) =>
        Some(
          RunNarrow.decodePrefixFor(RunColumns.interpret(op), n, op),
        )
      case PhysicalOp.Sort(child, SortForm.SortByIntValueDesc) =>
        plan match
          case Plan.RelOp(Rel.Sort(_, _, Some(SortKind.IntValueDesc)), Vector(_)) =>
            Some(
              RunNarrow.decodePrefixFor(
                Executor.Columns.Pairs(
                  RunSort.take(child, ColumnUse.ordinals(op), n),
                ),
                n,
                op,
              ),
            )
          case _ =>
            throw new IllegalStateException("SortByIntValueDesc expected a typed value sort")
      case other =>
        PartitionPreserving.of(other).map(count => prefixOf(other, count, n))

  /**
   * First `n` values in partition order. Decoding stops once `n` values are in hand, and every
   * batch of a partition contributes before the next partition is read. Each returned chunk is
   * appended once, in order.
   *
   * A partition-preserving pair, long-pair, triple, or string-pair filter stack, including a stack
   * of one, decodes a prefix of [[FilterChain.selected]]. The decoder sees `min(remaining, count)`
   * rows, so the rest of the index is not read and the stack is not gathered. Any other plan uses
   * [[RunNarrow.decodePrefixFor]].
   */
  private def prefixOf(op: PhysicalOp, count: Int, n: Int): Seq[Any] =
    val ordinals = ColumnUse.ordinals(op)
    takeChunks(
      n,
      Iterator.range(0, count).map { index => (remaining: Int) =>
        FilterChain.selected(
          op,
          Some(index),
          preserveAbsence = false,
          ordinals,
        ) match
          case Some(parts) => prefixSelected(parts, op, remaining)
          case None =>
            RunNarrow.decodePrefixFor(
              RunColumns.interpret(op, Some(index)),
              remaining,
              op,
            )
      },
    )

  /** Prefix of one partition's selection. Later batches are not decoded once `limit` is filled. */
  private def prefixSelected(parts: Vector[Selected], op: PhysicalOp, limit: Int): Seq[Any] =
    takeChunks(
      limit,
      parts.iterator.map { selected => (remaining: Int) =>
        decodeSelected(selected, math.min(remaining, selected.count), op)
      },
    )

  /** `count` rows of `selected`, in index order. */
  private def decodeSelected(selected: Selected, count: Int, op: PhysicalOp): Seq[Any] =
    op.kind match
      case PhysicalOp.Kind.Pairs =>
        BatchCodec.decodeIntPairs(selected.batch, selected.rows, count)
      case PhysicalOp.Kind.LongPairs =>
        BatchCodec.decodeLongPairs(selected.batch, selected.rows, count)
      case PhysicalOp.Kind.Triples =>
        BatchCodec.decodeIntTriples(selected.batch, selected.rows, count)
      case PhysicalOp.Kind.StringPairs =>
        BatchCodec.decodeStringPairs(selected.batch, selected.rows, count)
      case other =>
        throw new ColumnarFallback(
          s"selection decode expected pairs, long pairs, triples, or string pairs, got $other",
        )

  /** Append chunks in order and stop once `limit` elements are stored. */
  @SuppressWarnings(Array("org.wartremover.warts.MutableDataStructures"))
  private[execution] def takeChunks[A](limit: Int, producers: Iterator[Int => Seq[A]]): Seq[A] =
    val acc = List.newBuilder[A]

    @tailrec
    def read(taken: Int): Unit =
      if (taken < limit && producers.hasNext) then
        val produce = producers.next()
        val chunk = produce(limit - taken)
        acc ++= chunk
        read(taken + chunk.length)

    read(0)
    acc.result()

  /**
   * True when `plan` is a pair-slot filter stack whose source is an int-pair scan.
   * [[PredicatePlan.selectionSteps]] is defined for key, value, and row atoms, including a stack
   * of one. An empty stack, a long or string pair, a triple, and a stack reached through a map are
   * false, and [[finishedCount]] runs them.
   */
  private[execution] def countsFilteredPairs(op: PhysicalOp): Boolean =
    PredicatePlan.childOf(op) match
      case PhysicalOp.Scan(PhysicalOp.Kind.Pairs, _) =>
        PredicatePlan.compile(op).flatMap(PredicatePlan.selectionSteps) match
          case Some(steps) => steps.forall(pairCountStep)
          case None => false
      case _ => false

  private def pairCountStep(step: Selection.Step): Boolean = step match
    case Selection.Step.Int32(_, _) | Selection.Step.IntPair(_) => true
    case Selection.Step.Int64(_, _) | Selection.Step.Float64(_, _) | Selection.Step.Bool(_, _) |
        Selection.Step.Utf8(_, _) | Selection.Step.IntTriple(_, _) | Selection.Step.LongPair(_) |
        Selection.Step.StringPair(_) =>
      false

  /**
   * Counts the admitted stack over the source columns. A count does not read a copied batch, so
   * the scan is not encoded. Owned arrays are cut into span pieces — the piece policy of
   * [[Executor.inPieces]], the one the typed pair fold's stripes use — and counted on the SQL
   * count kernel, in parallel, each visited range wrapping its partition arrays without copying
   * them ([[PairSourceCount]]). A span piece amortizes the wrap and the plan the kernel builds per
   * range; a morsel cut would build one per few thousand rows. A boxed partition is one pass that
   * keeps a null absent and does not retain a batch. `encoded` is a no-op while the pair filter
   * still demands both columns, so the steps stay on those logical ordinals.
   */
  private[execution] def countFilteredPairs(op: PhysicalOp): Long =
    val compiled = PredicatePlan.compile(op).getOrElse(missingPairCount)
    val ordinals = ColumnUse.ordinals(op)
    val steps = PredicatePlan
      .selectionSteps(PredicatePlan.encoded(compiled, ordinals))
      .getOrElse(missingPairCount)
      .toList
    val partitions = PredicatePlan.childOf(op) match
      case PhysicalOp.Scan(PhysicalOp.Kind.Pairs, scanned) => scanned
      case _ => missingPairCount
    val rows = partitions.iterator.map(_.data.size.toLong).sum
    val workers = math.max(parallelism, 1)
    // The piece policy of [[Executor.inPieces]] and [[RunColumns.foldPairGroup]]: a partition is
    // cut when it is longer than the span, into pieces of about `rows / workers` rows, at least
    /* [[ExecutorBounded.PieceRows]]. The cap keeps the span an `Int` cut size; no partition is
     * longer */
    // than an `Int`, so a capped span still cuts nothing.
    val span =
      math
        .min(math.max(ExecutorBounded.PieceRows.toLong, rows / workers + 1), Int.MaxValue.toLong)
        .toInt
    pairFold(partitions, span, parallelism) { (partition, keys, values, start, length) =>
      PairFoldTrace.record(partition, start, length)
      PairSourceCount.count(keys, values, start, length, steps)
    } { boxed =>
      boxedPair(boxed, steps, counting = true, measureOrdinal = 0)
    }

  private def missingPairCount: Nothing =
    throw new IllegalStateException("pair filter count lost its scan")

  private[execution] def finishedCount(plan: Plan[?], op: PhysicalOp): Option[Long] =
    op match
      case PhysicalOp.Agg(child, AggForm.GroupedDecode, _) =>
        Some(GroupedDecode.count(plan, child))
      case group @ PhysicalOp.Agg(_, AggForm.GroupByKey, _) =>
        Some(GroupByKeyCount.of(group))
      case group if CountByGroup.decodes(group) =>
        // A typed count over a pair stack counts the group rows the count route publishes, the
        /* same arm a Pairs-kind count fell through to. The Columns arm below would count wide
         * rows. */
        Some(MatchCount.of(plan, group, activeQueryContext))
      case group if ExtremumByGroup.decodes(group) =>
        // A typed min or max over a pair stack counts the group rows the extremum route
        // publishes — a key whose values are all null emits no row — the same arm a Pairs-kind
        // count fell through to. The Columns arm below would count wide rows.
        Some(MatchCount.of(plan, group, activeQueryContext))
      case group if CountSumByGroup.decodes(group) =>
        // A typed count-sum over a pair stack counts the group rows the count-sum route
        // publishes — a key whose values are all null still emits a row — the same arm a
        // Pairs-kind count fell through to. The Columns arm below would count wide rows.
        Some(MatchCount.of(plan, group, activeQueryContext))
      case _ if op.kind eq PhysicalOp.Kind.Columns =>
        Some(Executor.rowCount(op, activeQueryContext))
      case _ =>
        Some(MatchCount.of(plan, op, activeQueryContext))

  /** Grouped sum of int pairs from a pair source, or [[scala.None]] to run on rows. */
  private[execution] def groupedSum(plan: Plan[?], query: QueryContext): Option[Long] =
    if (!query.conf.columnarExecution) then None
    else
      val (base, steps) = peelPairOps(plan)
      base match
        case source: Plan.Source[_] =>
          try runGroupedSum(source, steps)
          catch case _: ColumnarFallback => None
        case _ => None

  private[execution] def sumInt(plan: Plan[?], op: PhysicalOp): Long =
    (plan, op) match
      case (Plan.Source(_, _), PhysicalOp.Scan(PhysicalOp.Kind.Ints, partitions)) =>
        ColumnReduce.sumInt32(SourceEncode.encodeInts(partitions))
      case (_, PhysicalOp.Filter(child, PhysicalOp.Slot.Element, _)) if isInt(child) =>
        val keep = PredicatePlan.int32Filter(op)
        foldMorsels(RunNarrow.batchesOf(RunColumns.interpret(child))) { morsel =>
          val column = Int32Pipeline.singleInt(morsel.batch)
          Int32Pipeline.sumFiltered(column, morsel.start, morsel.length, keep)
        }
      case (_, PhysicalOp.Pipeline(child, steps)) if isInt(child) =>
        foldMorsels(RunNarrow.batchesOf(RunColumns.interpret(child))) { morsel =>
          ColumnarQuery.sumInts(morsel, steps)
        }
      case (
            Plan.RelOp(
              Rel.Project(_, _, Some(ColumnPick.Value)),
              Vector(Plan.RelOp(Rel.Project(_, spec, Some(ColumnPick.Value)), Vector(_))),
            ),
            PhysicalOp.Column(PhysicalOp.MapValue(child, mapper), 1),
          ) if spec.nonEmpty && (child.kind eq PhysicalOp.Kind.Pairs) =>
        // Named erasure boundary. The descriptor check verified the declared `Int => Int` shape
        // before lowering, so this cast is safe.
        @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
        val fn = mapper.asInstanceOf[Int => Int]
        foldSliced(RunNarrow.pairsOf(RunColumns.interpret(child))) { batch =>
          ColumnReduce.sumMappedInt32(batch, ordinal = 1, value => fn(value))
        }
      case (
            Plan.RelOp(Rel.Project(_, spec, Some(ColumnPick.Key)), Vector(grouped)),
            PhysicalOp.Column(agg @ PhysicalOp.Agg(_, AggForm.CountByKey, _), 0),
          ) if spec.isEmpty =>
        grouped match
          case Plan.RelOp(Rel.Aggregate(_, _, _, Some(AggKind.GroupByKey)), _) =>
            // The child kind is Pairs, but the kernel publishes distinct keys, not pair batches.
            ColumnReduce.sumInt32(
              RunNarrow.batchesOf(RunColumns.interpret(op)),
            )
          case _ =>
            sumPairColumn(agg, ordinal = 0)
      case (
            Plan.RelOp(Rel.Project(_, spec, Some(ColumnPick.Key)), Vector(_)),
            PhysicalOp.Column(child, 0),
          ) if spec.isEmpty =>
        sumPairColumn(child, ordinal = 0)
      case (
            Plan.RelOp(Rel.Project(_, spec, Some(ColumnPick.Value)), Vector(_)),
            PhysicalOp.Column(child, 1),
          ) if spec.isEmpty && (child.kind ne PhysicalOp.Kind.StringPairs) =>
        sumPairColumn(child, ordinal = 1)
      case _ =>
        ColumnReduce.sumInt32(
          RunNarrow.batchesOf(RunColumns.interpret(op)),
        )

  private[execution] def sumLong(plan: Plan[?], op: PhysicalOp): Long =
    (plan, op) match
      case (Plan.Source(_, _), PhysicalOp.Scan(PhysicalOp.Kind.Longs, partitions)) =>
        ColumnReduce.sumInt64(SourceEncode.encodeLongs(partitions), 0)
      case (_, PhysicalOp.Filter(child, PhysicalOp.Slot.Element, _)) if isLong(child) =>
        val keep = PredicatePlan.int64Filter(op)
        foldMorsels(RunNarrow.batchesOf(RunColumns.interpret(child))) { morsel =>
          val column = Int64Pipeline.single(morsel.batch)
          Int64Pipeline.sum(
            column,
            morsel.start,
            morsel.length,
            List(Int64Pipeline.Step.Filter(keep)),
          )
        }
      case (_, PhysicalOp.Pipeline(child, steps)) if isLong(child) =>
        foldMorsels(RunNarrow.batchesOf(RunColumns.interpret(child))) { morsel =>
          ColumnarQuery.sumLongs(morsel, steps)
        }
      case _ =>
        ColumnReduce.sumInt64(
          RunNarrow.batchesOf(RunColumns.interpret(op)),
          0,
        )

  private[execution] def sumDouble(plan: Plan[?], op: PhysicalOp): Double = (plan, op) match
    case (Plan.Source(_, _), PhysicalOp.Scan(PhysicalOp.Kind.Floats, partitions)) =>
      ColumnReduce.sumFloat64(SourceEncode.encodeFloats(partitions))
    case (_, PhysicalOp.Filter(child, PhysicalOp.Slot.Element, _)) if isFloat(child) =>
      val keep = PredicatePlan.float64Filter(op)
      foldDouble(RunNarrow.batchesOf(RunColumns.interpret(child))) { batch =>
        Float64Pipeline.sumFiltered(batch, keep)
      }
    case (_, PhysicalOp.Pipeline(child, steps)) if isFloat(child) =>
      foldDouble(RunNarrow.batchesOf(RunColumns.interpret(child))) { batch =>
        ColumnarQuery.sumFloats(batch, steps)
      }
    case _ =>
      ColumnReduce.sumFloat64(
        RunNarrow.batchesOf(RunColumns.interpret(op)),
      )

  private def runGroupedSum(source: Plan.Source[?], steps: List[PairStep]): Option[Long] =
    if (!groupedPairSource(source)) then None
    else
      // `steps` already names every filter. This copy runs none of them.
      val parts = SourceEncode.encodeGroupedPairs(source.partitions)
      val grouped = ColumnPipeline.sumByKey(
        parts,
        keyOrdinal = 0,
        valueOrdinal = 1,
        numPartitions = shuffleWidth,
        parallelism = parallelism,
        batchSize = batchSize,
        steps = steps.toVector,
      )
      Some(ColumnReduce.sumInt64(grouped, ordinal = 1))

  private[execution] def isInt(op: PhysicalOp): Boolean = op.kind match
    case PhysicalOp.Kind.Ints => true
    case _ => false

  private[execution] def isFloat(op: PhysicalOp): Boolean = op.kind match
    case PhysicalOp.Kind.Floats => true
    case _ => false

  private[execution] def isLong(op: PhysicalOp): Boolean = op.kind match
    case PhysicalOp.Kind.Longs => true
    case _ => false

  /**
   * Sum one int column of a pair plan. `ordinal` is 0 for keys and 1 for values. A filter stack
   * over an int-pair scan adds in the pair fold and does not build a survivor index or a gathered
   * batch. The stack is the one [[countsFilteredPairs]] admits, and only when the encoded columns
   * include that ordinal. Any other shape still interprets and sums the projected column.
   */
  private def sumPairColumn(child: PhysicalOp, ordinal: Int): Long =
    sumFilteredPairs(child, ordinal).getOrElse(
      foldSliced(RunNarrow.pairsOf(RunColumns.interpret(child))) { batch =>
        ColumnReduce.sumInt32At(batch, ordinal)
      },
    )

  /**
   * True when [[countsFilteredPairs]] admits `plan` and `ordinal` is the projected pair column.
   * Keys are ordinal 0 and values are ordinal 1.
   */
  private def sumsFilteredPairs(op: PhysicalOp, ordinal: Int): Boolean =
    (ordinal == 0 || ordinal == 1) &&
      countsFilteredPairs(op) &&
      ColumnUse.ordinals(op).contains(ordinal)

  /**
   * Sums the admitted stack over the source columns. The total is a `Long` and nothing downstream
   * reads a copied batch, so the scan is not encoded. A null component stays absent, so a null
   * measure adds nothing and a null filter slot still fails the row. Steps keep the logical
   * ordinals of the two source columns. A shape that admission rejects returns `None`, so the
   * caller falls back rather than throwing.
   */
  private def sumFilteredPairs(op: PhysicalOp, ordinal: Int): Option[Long] =
    if (!sumsFilteredPairs(op, ordinal)) then None
    else
      for
        compiled <- PredicatePlan.compile(op)
        steps <- PredicatePlan.selectionSteps(compiled).map(_.toList)
        partitions <- PredicatePlan.childOf(op) match
          case PhysicalOp.Scan(PhysicalOp.Kind.Pairs, scanned) => Some(scanned)
          case _ => None
      yield pairSum(partitions, steps, ordinal, batchSize, parallelism)

  /**
   * Fold `fn` over morsels of the batches `op` produces. Each batch is cut with [[Morsels.of]] and
   * those morsels run on the scheduler, one visit each. An empty batch is one zero-length morsel.
   * A kernel that must see the whole batch uses [[foldWholeBatches]].
   */
  private[execution] def foldInterpreted(op: PhysicalOp)(fn: Morsel => Long): Long =
    foldMorsels(batchesFor(op))(fn)

  /**
   * Fold `fn` over the batches `op` produces, on the caller. The kernel sees each whole batch and
   * must handle any length, including zero. Nothing is cut into morsels. `fn` runs once per batch,
   * including an empty batch.
   */
  private[execution] def foldWholeBatches(op: PhysicalOp)(fn: ColumnBatch => Long): Long =
    batchesFor(op).foldLeft(0L)((total, batch) => total + fn(batch))

  /**
   * The batches `op` produces. Both fold entry points interpret through here, so they cannot
   * drift.
   */
  private def batchesFor(op: PhysicalOp): Vector[ColumnBatch] =
    RunNarrow.batchesOf(RunColumns.interpret(op))

  /** Int and long element folds. Each morsel shares its batch. */
  private def foldMorsels(parts: Vector[ColumnBatch])(fn: Morsel => Long): Long =
    if (parts.isEmpty) then 0L
    else
      val morsels = parts.flatMap(part => Morsels.of(part, batchSize))
      val partials = MorselScheduler.map(morsels, parallelism)((_, morsel) => fn(morsel))
      partials.foldLeft(0L)(_ + _)

  /**
   * Copied slices. Pair-column sums still use this, including [[ColumnReduce.sumMappedInt32]]. Int
   * and long element folds use [[foldMorsels]].
   */
  private def foldSliced(parts: Vector[ColumnBatch])(fn: ColumnBatch => Long): Long =
    if (parts.isEmpty) then 0L
    else
      val slices = parts.flatMap(part => ColumnBatches.slice(part, batchSize))
      val partials = MorselScheduler.map(slices, parallelism)((_, slice) => fn(slice))
      partials.foldLeft(0L)(_ + _)

  private def foldDouble(parts: Vector[ColumnBatch])(fn: ColumnBatch => Double): Double =
    if (parts.isEmpty) then 0.0
    else
      // One left fold per partition. Double addition is not associative, so morsel totals
      // would not match a scan of the whole column.
      val partials = MorselScheduler.map(parts, parallelism)((_, part) => fn(part))
      partials.foldLeft(0.0)(_ + _)

  /**
   * One cut range of a pair source. The fold sets the cut size: a sum cuts morsels, a count cuts
   * span pieces. `partition` is the scan position, which [[PairFoldTrace]] records.
   */
  private enum PairPiece:
    case Owned(partition: Int, keys: Array[Int], values: Array[Int], start: Int, length: Int)
    case Boxed(rows: Iterable[?])

  private def pairSum(
      partitions: Seq[Partition[?]],
      steps: List[Selection.Step],
      measureOrdinal: Int,
      batchSize: Int,
      parallelism: Int,
  ): Long =
    require(
      measureOrdinal == 0 || measureOrdinal == 1,
      s"sum ordinal $measureOrdinal is not a pair column",
    )
    pairFold(partitions, batchSize, parallelism) { (_, keys, values, start, length) =>
      PairSourceFold.sum(keys, values, start, length, steps, measureOrdinal)
    } { rows =>
      boxedPair(rows, steps, counting = false, measureOrdinal = measureOrdinal)
    }

  private def pairFold(
      partitions: Seq[Partition[?]],
      cut: Int,
      parallelism: Int,
  )(
      owned: (Int, Array[Int], Array[Int], Int, Int) => Long,
  )(
      boxedRows: Iterable[?] => Long,
  ): Long =
    val pieces = pairCuts(partitions, cut)
    if (pieces.isEmpty) then 0L
    else
      val partials = MorselScheduler.map(pieces, parallelism) { (_, piece) =>
        piece match
          case PairPiece.Owned(partition, keys, values, start, length) =>
            owned(partition, keys, values, start, length)
          case PairPiece.Boxed(rows) => boxedRows(rows)
      }
      partials.foldLeft(0L)(_ + _)

  private def pairCuts(
      partitions: Seq[Partition[?]],
      cut: Int,
  ): Vector[PairPiece] =
    partitions.toVector.zipWithIndex.flatMap { (partition, index) =>
      partition.data match
        case owned: IntPairArrays =>
          ColumnBatches.cuts(owned.keys.length, cut).map { case (start, length) =>
            PairPiece.Owned(index, owned.keys, owned.values, start, length)
          }
        case other =>
          // Named erasure boundary. Classification already selected `(Int, Int)` elements.
          // `productElement` keeps a null component absent.
          Vector(PairPiece.Boxed(other))
    }

  /**
   * One pass over boxed pairs. `counting` adds one per survivor. Otherwise `measureOrdinal` is
   * widened before the add. A null component fails a step that reads it and is not passed to that
   * predicate. A null measure adds nothing.
   */
  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
      "org.wartremover.warts.Var",
    ),
  )
  private def boxedPair(
      rows: Iterable[?],
      steps: List[Selection.Step],
      counting: Boolean,
      measureOrdinal: Int,
  ): Long =
    require(steps.nonEmpty, "a filter stack needs a predicate")
    pairRequireSteps(steps)
    val iterator = PairRow.iterator(rows)
    var total = 0L
    while (iterator.hasNext) {
      val pair = PairRow.read(iterator.next())
      var keyPresent = false
      var key = 0
      var valuePresent = false
      var value = 0
      pair.productElement(0) match
        case null => keyPresent = false
        case found: Int =>
          keyPresent = true
          key = found
        case other =>
          pairReject(other, "key")
      pair.productElement(1) match
        case null => valuePresent = false
        case found: Int =>
          valuePresent = true
          value = found
        case other =>
          pairReject(other, "value")
      if (pairKeeps(steps, keyPresent, key, valuePresent, value)) then
        if (counting) then total += 1L
        else
          val present = if (measureOrdinal == 0) then keyPresent else valuePresent
          if (present) then
            val stored = if (measureOrdinal == 0) then key else value
            total += stored.toLong
    }
    total

  @tailrec
  private def pairRequireSteps(steps: List[Selection.Step]): Unit =
    steps match
      case Nil => ()
      case Selection.Step.Int32(column, _) :: rest =>
        require(column == 0 || column == 1, s"count ordinal $column is not a pair column")
        pairRequireSteps(rest)
      case Selection.Step.IntPair(_) :: rest =>
        pairRequireSteps(rest)
      case _ =>
        require(false, "count steps are int slots or int pairs")

  @tailrec
  private def pairKeeps(
      steps: List[Selection.Step],
      keyPresent: Boolean,
      key: Int,
      valuePresent: Boolean,
      value: Int,
  ): Boolean =
    steps match
      case Nil => true
      case step :: rest =>
        if (pairKeepsStep(step, keyPresent, key, valuePresent, value)) then
          pairKeeps(rest, keyPresent, key, valuePresent, value)
        else false

  private def pairKeepsStep(
      step: Selection.Step,
      keyPresent: Boolean,
      key: Int,
      valuePresent: Boolean,
      value: Int,
  ): Boolean =
    step match
      case Selection.Step.Int32(0, predicate) => keyPresent && predicate(key)
      case Selection.Step.Int32(1, predicate) => valuePresent && predicate(value)
      case Selection.Step.Int32(ordinal, _) =>
        require(false, s"count ordinal $ordinal is not a pair column")
        false
      case Selection.Step.IntPair(predicate) =>
        keyPresent && valuePresent && predicate(key, value)
      case Selection.Step.Int64(_, _) | Selection.Step.Float64(_, _) | Selection.Step.Bool(_, _) |
          Selection.Step.Utf8(_, _) | Selection.Step.IntTriple(_, _) | Selection.Step.LongPair(_) |
          Selection.Step.StringPair(_) =>
        require(false, "count steps are int slots or int pairs")
        false

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
    ),
  )
  private def pairReject(found: Any, role: String): Nothing =
    val name = found.asInstanceOf[AnyRef].getClass.getName
    throw new ColumnarFallback(s"pair component expected an Int $role, found $name")

/**
 * Test-only trace of the owned pair-count ranges: while a sink is installed, [[RunAction]] records
 * each visited `(partition, start, length)` here, so a test can prove every row range is visited
 * exactly once. Nothing in production installs a sink, and [[record]] is then a no-op.
 */
private[execution] object PairFoldTrace:

  private val current = new AtomicReference[Option[(Int, Int, Int) => Unit]](None)

  /** Records one owned count range. Does nothing while no sink is installed. */
  private[execution] def record(partition: Int, start: Int, length: Int): Unit =
    current.get() match
      case Some(trace) => trace(partition, start, length)
      case None => ()

  /**
   * Installs `trace` for `body`, then restores the sink it replaced. Count workers can call the
   * trace concurrently, so an installed trace must tolerate that.
   */
  private[execution] def withSink[A](trace: (Int, Int, Int) => Unit)(body: => A): A =
    val previous = current.getAndSet(Some(trace))
    try body
    finally current.set(previous)
