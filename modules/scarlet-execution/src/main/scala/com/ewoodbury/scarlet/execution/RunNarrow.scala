package com.ewoodbury.scarlet.execution

import scala.annotation.tailrec

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.{ColumnPick, Partition, Plan, Rel}

import Executor.Columns

/**
 * Narrow run arms of [[Executor]]: scan encode, pair projection, value maps, element pipelines,
 * the element-chain count, and decode for collect and take.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Any",
    "org.wartremover.warts.AsInstanceOf",
    "org.wartremover.warts.Throw",
  ),
)
private[execution] object RunNarrow:
  /** Encode the source partitions of a scan; `op` is the scan node. */
  private[execution] def scan(
      op: PhysicalOp,
      kind: PhysicalOp.Kind,
      partitions: Seq[Partition[?]],
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Columns =
    val selected = selectPartition(partitions, selectedPartition)
    kind match
      case PhysicalOp.Kind.Ints => Columns.Ints(SourceEncode.encodeInts(selected))
      case PhysicalOp.Kind.Longs => Columns.Longs(SourceEncode.encodeLongs(selected))
      case PhysicalOp.Kind.Floats => Columns.Floats(SourceEncode.encodeFloats(selected))
      case PhysicalOp.Kind.Float32s =>
        Columns.Floats(SourceEncode.encodeFloat32s(selected))
      case PhysicalOp.Kind.Pairs =>
        // A boxed pair keeps a null component absent. preserveAbsence still forces both columns.
        // A singleton demand encodes only the ordinal ColumnUse asked for.
        val encoded =
          if (preserveAbsence) then SourceEncode.encodeGroupedPairs(selected)
          else SourceEncode.encodePairs(selected, ordinals)
        Columns.Pairs(encoded)
      case PhysicalOp.Kind.LongPairs =>
        Columns.LongPairs(SourceEncode.encodeLongPairs(selected, ordinals))
      case PhysicalOp.Kind.Strings => Columns.Strings(SourceEncode.encodeStrings(selected))
      case PhysicalOp.Kind.Bools => Columns.Bools(SourceEncode.encodeBools(selected))
      case PhysicalOp.Kind.StringPairs => StringPairWalk.encoded(selected, ordinals)
      case PhysicalOp.Kind.Triples | PhysicalOp.Kind.LongCounts | PhysicalOp.Kind.LongTriples |
          PhysicalOp.Kind.StringTriples | PhysicalOp.Kind.GroupedInts |
          PhysicalOp.Kind.GroupedStrings | PhysicalOp.Kind.GroupedLongs |
          PhysicalOp.Kind.LongOuter | PhysicalOp.Kind.StringOuter | PhysicalOp.Kind.CountSums |
          PhysicalOp.Kind.LongCountSums | PhysicalOp.Kind.StringCountSums |
          PhysicalOp.Kind.GroupedIntLongs | PhysicalOp.Kind.IntLongTriples |
          PhysicalOp.Kind.IntLongOuter | PhysicalOp.Kind.Columns =>
        throw new IllegalStateException(
          s"no interpreter arm for ${op.shape}",
        )

  /**
   * Count an element chain without writing it. An int or long chain is one `Pipeline` over an int
   * scan, `keys`, `values`, or `mapValues(...).values` (ints), or a long scan; a map-only chain
   * keeps null slots.
   */
  private[execution] def trailingCount(plan: Plan[?], op: PhysicalOp): Option[Long] = op match
    case PhysicalOp.Pipeline(child, steps) =>
      val base = PlanNarrow.below(plan, steps.size)
      if aligned(base, child) then
        Some(RunAction.foldInterpreted(child)(ColumnarQuery.countLonger(_, steps)))
      else if longAligned(base, child) then
        Some(RunAction.foldInterpreted(child)(ColumnarQuery.countLongs(_, steps)))
      else None
    case _ => countLiteralStrings(plan, op)

  /**
   * String scan under only dictionary literal filters. The groups are
   * [[PredicatePlan.literalGroups]] for that same step count; any other filter or a map is `None`.
   */
  private def countLiteralStrings(plan: Plan[?], op: PhysicalOp): Option[Long] =
    literalBase(op, 0).flatMap { (baseOp, depth) =>
      val (basePlan, steps) = PlanNarrow.elementSteps(plan, Int.MaxValue)
      val groups = PredicatePlan.compile(op).flatMap { compiled =>
        if compiled.atoms.length == depth then PredicatePlan.literalGroups(compiled) else None
      }
      groups.filter(_ => depth == steps.length && stringAligned(basePlan)).map { found =>
        RunAction.foldWholeBatches(baseOp)(ColumnKernel.countByGroups(_, 0, found))
      }
    }

  @tailrec
  private def literalBase(op: PhysicalOp, seen: Int): Option[(PhysicalOp, Int)] = op match
    case scan @ PhysicalOp.Scan(PhysicalOp.Kind.Strings, _) => Some((scan, seen))
    case PhysicalOp.Filter(child, PhysicalOp.Slot.Element, _) => literalBase(child, seen + 1)
    case _ => None

  private def aligned(plan: Plan[?], op: PhysicalOp): Boolean = (plan, op) match
    case (_: Plan.Source[_], PhysicalOp.Scan(PhysicalOp.Kind.Ints, _)) => true
    case (
          Plan.RelOp(Rel.Project(_, spec, Some(ColumnPick.Key)), _, _),
          PhysicalOp.Column(child, 0),
        ) if spec.isEmpty =>
      child.kind eq PhysicalOp.Kind.Pairs
    case (
          Plan.RelOp(Rel.Project(_, spec, Some(ColumnPick.Value)), _, _),
          PhysicalOp.Column(child, 1),
        ) if spec.isEmpty =>
      child.kind eq PhysicalOp.Kind.Pairs
    case _ => false

  private def longAligned(plan: Plan[?], op: PhysicalOp): Boolean = (plan, op) match
    case (_: Plan.Source[_], PhysicalOp.Scan(PhysicalOp.Kind.Longs, _)) => true
    case _ => false

  private def stringAligned(plan: Plan[?]): Boolean = plan match
    case _: Plan.Source[_] => true
    case _ => false

  private[execution] def pairProjection(
      child: PhysicalOp,
      ordinal: Int,
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Columns =
    if (IntLongParents.widened(child)) then
      IntLongParents.project(child, ordinal, selectedPartition, preserveAbsence, ordinals)
    else
      val projected = RunColumns.interpretAt(
        child,
        selectedPartition,
        preserveAbsence,
        ordinals,
      )
      val columns = projectColumn(pairBatches(child, projected), ordinal)
      StringPairWalk.wrapColumn(child.kind, columns, ordinal)

  /** The pair batches `child` produced. A wrong column type is a planner bug, not a fallback. */
  private[execution] def pairBatches(child: PhysicalOp, columns: Columns): Vector[ColumnBatch] =
    KindTable.pairArm(child) match
      case Some(KindTable.PairArm.LongPairs) => longPairsOf(columns)
      case Some(KindTable.PairArm.IntPairs) => pairsOf(columns)
      case Some(KindTable.PairArm.StringPairs) => StringPairWalk.batches(columns)
      case None =>
        throw new IllegalStateException("columnar projection expected a pair")

  private[execution] def projectColumn(
      parts: Vector[ColumnBatch],
      ordinal: Int,
  ): Vector[ColumnBatch] =
    parts.map { batch =>
      // A singleton encode stores the demanded ordinal at index 0.
      ColumnBatches.takeColumn(batch, encodedIndex(batch, ordinal))
    }

  private[execution] def mapIntValues(columns: Columns, mapper: Any): Columns =
    // Named erasure boundary. Lowering checked the declared `Int => Int` shape, so this cast
    // is safe.
    @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
    val fn = mapper.asInstanceOf[Int => Int]
    Columns.Pairs(
      onEachMorsel(pairsOf(columns)) { morsel =>
        ColumnKernel.projectInt32(
          morsel.batch,
          1,
          morsel.start,
          morsel.length,
          value => fn(value),
        )
      },
    )

  private[execution] def mapLongValues(columns: Columns, mapper: Any): Columns =
    // Named erasure boundary. Lowering checked `Long => Long` via FunctionWitness, so this cast
    // is safe. A null value stays null and is not passed to the mapper. A null key is left as it
    // is.
    @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
    val fn = mapper.asInstanceOf[Long => Long]
    Columns.LongPairs(
      onEachMorsel(longPairsOf(columns)) { morsel =>
        ColumnKernel.projectInt64(
          morsel.batch,
          1,
          morsel.start,
          morsel.length,
          value => fn(value),
        )
      },
    )

  /** Index of `ordinal` after a one-column encode. Both columns keep their indexes. */
  private[execution] def encodedIndex(batch: ColumnBatch, ordinal: Int): Int =
    if (batch.columns.length == 1) then 0 else ordinal

  private[execution] def batchesOf(columns: Columns): Vector[ColumnBatch] = columns match
    case Columns.Ints(parts) => parts
    case Columns.Longs(parts) => parts
    case Columns.Floats(parts) => parts
    case Columns.Pairs(parts) => parts
    case Columns.LongPairs(parts) => parts
    case Columns.LongCounts(parts) => parts
    case Columns.CountSums(parts) => parts
    case Columns.LongCountSums(parts) => parts
    case Columns.StringCountSums(parts) => parts
    case Columns.Triples(parts) => parts
    case Columns.LongTriples(parts) => parts
    case Columns.Strings(parts) => parts
    case Columns.Bools(parts) => parts
    case Columns.StringPairs(parts) => parts
    case Columns.StringTriples(parts) => parts
    case Columns.Outer(parts, _) => parts
    case Columns.GroupedInts(_) | Columns.GroupedStrings(_) | Columns.GroupedLongs(_) |
        Columns.GroupedIntLongs(_) =>
      throw new IllegalStateException("grouped batches are not column batches")

  private[execution] def selectPartition[P](
      partitions: Seq[P],
      selectedPartition: Option[Int],
  ): Seq[P] = selectedPartition match
    case None => partitions
    case Some(index) => partitions.slice(index, index + 1)

  /**
   * Decode `columns` for collect and take. [[decodeWith]] picks the pair, triple, and long
   * decoders from the physical op. A key map and an int-pair project keep a null. Every other int
   * pair rejects a clear bit. Outer joins are [[Columns.Outer]].
   * [[KernelChoice.IntLongProjectSum]] is [[decodeIntLongSums]], not the `[Int32, Int64]` schema
   * of a triple project. A grouped batch decodes to `(K, Iterable[V])`. An int-long group keeps a
   * null value.
   */
  private[execution] def decodeFor(columns: Columns, op: PhysicalOp): Seq[Partition[?]] =
    decodeRouted(columns, op)

  /** Interpret `op` and decode it with the binder's tag. */
  private[execution] def decodeLowered(op: PhysicalOp): Seq[Partition[?]] =
    decodeFor(RunColumns.interpret(op), op)

  private[execution] def decodeRouted(
      columns: Columns,
      op: PhysicalOp,
  ): Seq[Partition[?]] =
    if (KindTable.decodesAsIntLongSum(op)) then intLongSums(columns)
    else if (IntLongMapRun.decodes(op)) then IntLongMapRun.partitions(columns)
    else if (IntLongJoinColumns.decodes(op)) then IntLongJoinColumns.partitions(columns)
    else if (op.kind eq PhysicalOp.Kind.Float32s) then float32Partitions(columns, op)
    else
      ColumnDecode.partitions(
        columns,
        ColumnDecoders.ints(op),
        ColumnDecoders.intPairs(op),
        ColumnDecoders.longs(op),
        ColumnDecoders.triples(op),
        ColumnDecoders.floats(op),
      )

  /** Groups of an int-long reduce. A non-pair batch is a bug in the arm, not a row fallback. */
  private[execution] def intLongSums(columns: Columns): Seq[Partition[?]] = columns match
    case Columns.Pairs(parts) =>
      parts.map(batch => Partition(decodeIntLongSums(batch)))
    case _ =>
      throw new IllegalStateException("int-long reduceByKey expected pair batches")

  /**
   * One int-key, long-value group batch as `(Int, Long)` rows. Every row must be present in both
   * columns, and the columns must have the same length. A hole is a bad batch, not a zero pair.
   */
  private[execution] def decodeIntLongSums(batch: ColumnBatch): Vector[(Int, Long)] =
    val keys = ColumnHash.int32At(batch, 0)
    val values = ColumnHash.int64At(batch, 1)
    require(keys.length == values.length, "key and value columns differ in length")
    val rows = keys.length
    Vector.tabulate(rows) { row =>
      require(keys.isValid(row) && values.isValid(row), s"null sum pair at row $row")
      (keys.values(row), values.values(row))
    }

  /**
   * Prefix of [[decodeFor]]. The same op chooses the int, int-pair, long, and triple decoders.
   * `limit <= 0` returns empty without reading a batch.
   */
  private[execution] def decodePrefixFor(columns: Columns, limit: Int, op: PhysicalOp): Seq[Any] =
    if (IntLongMapRun.decodes(op)) then IntLongMapRun.prefix(columns, limit)
    else if (IntLongJoinColumns.decodes(op)) then IntLongJoinColumns.prefix(columns, limit)
    else if (op.kind eq PhysicalOp.Kind.Float32s) then float32Prefix(columns, limit, op)
    else
      decodePrefixWith(
        columns,
        limit,
        ColumnDecoders.ints(op),
        ColumnDecoders.intPairs(op),
        ColumnDecoders.longs(op),
        ColumnDecoders.triples(op),
        ColumnDecoders.floats(op),
      )

  private[execution] def decodePrefixWith(
      columns: Columns,
      limit: Int,
      decodeInts: (ColumnBatch, Int) => Seq[Int],
      decodePairs: (ColumnBatch, Int) => Seq[(Int, Int)],
      decodeLongs: (ColumnBatch, Int) => Seq[Long],
      decodeTriples: (ColumnBatch, Int) => Seq[(Int, (Int, Int))],
      decodeFloats: (ColumnBatch, Int) => Seq[Double],
  ): Seq[Any] =
    if (limit <= 0) then Seq.empty
    else
      columns match
        case Columns.Ints(parts) =>
          prefixRows(parts, limit, decodeInts)
        case Columns.Longs(parts) =>
          prefixRows(parts, limit, decodeLongs)
        case Columns.Floats(parts) =>
          prefixRows(parts, limit, decodeFloats)
        case Columns.Pairs(parts) =>
          prefixRows(parts, limit, decodePairs)
        case Columns.LongCounts(parts) =>
          prefixRows(parts, limit, (batch, rows) => BatchCodec.decodeLongCounts(batch, rows))
        case Columns.CountSums(parts) =>
          prefixRows(parts, limit, (batch, rows) => BatchCodec.decodeCountSums(batch, rows))
        case Columns.LongCountSums(parts) =>
          prefixRows(parts, limit, (batch, rows) => BatchCodec.decodeLongCountSums(batch, rows))
        case Columns.StringCountSums(parts) =>
          prefixRows(parts, limit, (batch, rows) => BatchCodec.decodeStringCountSums(batch, rows))
        case Columns.LongPairs(parts) =>
          prefixRows(parts, limit, (batch, rows) => BatchCodec.decodeLongPairs(batch, rows))
        case Columns.Triples(parts) =>
          // Joins are not partition-preserving, so `take` does not reach this arm.
          prefixRows(parts, limit, decodeTriples)
        case Columns.LongTriples(parts) =>
          // Joins are not partition-preserving, so `take` does not reach this arm.
          prefixRows(parts, limit, BatchCodec.decodeLongTriplesPreservingAbsence)
        case Columns.Outer(parts, absent) =>
          prefixRows(parts, limit, (batch, rows) => ColumnDecode.outer(batch, absent, rows))
        case Columns.Strings(parts) =>
          prefixRows(parts, limit, (batch, rows) => BatchCodec.decodeStrings(batch, rows))
        case Columns.StringPairs(parts) =>
          prefixRows(parts, limit, (batch, rows) => BatchCodec.decodeStringPairs(batch, rows))
        case Columns.StringTriples(parts) =>
          // Joins are not partition-preserving, so `take` does not reach this arm.
          prefixRows(parts, limit, BatchCodec.decodeStringJoinKeepingNulls)
        case Columns.Bools(parts) =>
          prefixRows(parts, limit, (batch, rows) => BatchCodec.decodeBools(batch, rows))
        case Columns.GroupedInts(_) | Columns.GroupedStrings(_) | Columns.GroupedLongs(_) |
            Columns.GroupedIntLongs(_) =>
          throw new IllegalStateException("take refuses a grouped batch")

  private[execution] def prefixRows[A](
      parts: Vector[ColumnBatch],
      limit: Int,
      decode: (ColumnBatch, Int) => Seq[A],
  ): Seq[Any] =
    RunAction.takeChunks(
      limit,
      parts.iterator.map { batch => (remaining: Int) =>
        decode(batch, remaining)
      },
    )

  private[execution] def interpretPipeline(
      child: PhysicalOp,
      steps: List[PlanNarrow.ElementStep],
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Columns =
    pipeline(
      RunColumns.interpretAt(child, selectedPartition, preserveAbsence, ordinals),
      steps,
    )

  private def pipeline(
      columns: Columns,
      steps: List[PlanNarrow.ElementStep],
  ): Columns =
    def rejected: Nothing =
      throw new IllegalStateException("pipeline expects an int, long, float, or string column")

    columns match
      case Columns.Ints(parts) =>
        Columns.Ints(onEachMorsel(parts)(morsel => ColumnarQuery.ints(morsel, steps)))
      case Columns.Longs(parts) =>
        Columns.Longs(onEachMorsel(parts)(morsel => ColumnarQuery.longs(morsel, steps)))
      case Columns.Floats(parts) =>
        Columns.Floats(onEachMorsel(parts)(morsel => ColumnarQuery.floats(morsel, steps)))
      case Columns.Strings(parts) =>
        Columns.Strings(onEachMorsel(parts)(morsel => ColumnarQuery.strings(morsel, steps)))
      case Columns.Bools(_) | Columns.Pairs(_) | Columns.LongPairs(_) | Columns.LongCounts(_) |
          Columns.CountSums(_) | Columns.LongCountSums(_) | Columns.StringCountSums(_) |
          Columns.Triples(_) | Columns.LongTriples(_) | Columns.StringPairs(_) |
          Columns.StringTriples(_) | Columns.Outer(_, _) | Columns.GroupedInts(_) |
          Columns.GroupedStrings(_) | Columns.GroupedLongs(_) | Columns.GroupedIntLongs(_) =>
        rejected

  private[execution] def project(columns: Columns, mapper: Any): Columns = columns match
    case Columns.Floats(parts) => floatProject(parts, mapper)(onEachMorsel)
    case Columns.Triples(parts) =>
      // Named erasure boundary. The adapter returns Any. A type-changing triple throws
      // ColumnarFallback inside the kernel, before the output batch is published, instead of a
      // raw ClassCastException from this cast. The cast itself succeeds for any Function1.
      @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf", "org.wartremover.warts.Any"))
      val fn = mapper.asInstanceOf[((Int, (Int, Int))) => Any]
      val adapted: PairKernel.IntTripleMap = (key, left, right) => fn((key, (left, right)))
      Columns.Triples(onEachMorsel(parts) { morsel =>
        PairKernel.mapTriple(morsel.batch, morsel.start, morsel.length, adapted)
      })
    case Columns.Pairs(parts) =>
      // A non-int cell throws ColumnarFallback before publish. The Tuple2 witness is not a call.
      val adapted = IntPairProject.adapt(mapper)
      Columns.Pairs(onEachMorsel(parts) { morsel =>
        IntPairProject.project(morsel.batch, morsel.start, morsel.length, adapted)
      })
    case Columns.LongPairs(parts) =>
      // Child kind selected longs. A non-long cell throws ColumnarFallback before publish.
      val adapted = LongPairProject.adapt(mapper)
      Columns.LongPairs(onEachMorsel(parts) { morsel =>
        LongPairProject.project(morsel.batch, morsel.start, morsel.length, adapted)
      })
    case Columns.StringPairs(parts) => StringPairWalk.project(parts, mapper)
    case Columns.Ints(_) | Columns.Longs(_) | Columns.Strings(_) | Columns.Bools(_) |
        Columns.LongCounts(_) | Columns.CountSums(_) | Columns.LongCountSums(_) |
        Columns.StringCountSums(_) | Columns.LongTriples(_) | Columns.StringTriples(_) |
        Columns.Outer(_, _) | Columns.GroupedInts(_) | Columns.GroupedStrings(_) |
        Columns.GroupedLongs(_) | Columns.GroupedIntLongs(_) =>
      throw new IllegalStateException(
        s"columnar map expects ${elementColumnList(includeBooleans = false)}",
      )

  private[execution] def pairsOf(columns: Columns): Vector[ColumnBatch] = columns match
    case Columns.Pairs(parts) if parts.nonEmpty => parts
    case Columns.Pairs(_) =>
      throw new IllegalStateException("columnar pairs have no partitions")
    case Columns.Ints(_) | Columns.Longs(_) | Columns.Floats(_) | Columns.LongPairs(_) |
        Columns.LongCounts(_) | Columns.CountSums(_) | Columns.LongCountSums(_) |
        Columns.StringCountSums(_) | Columns.Triples(_) | Columns.LongTriples(_) |
        Columns.Strings(_) | Columns.Bools(_) | Columns.StringPairs(_) | Columns.StringTriples(_) |
        Columns.Outer(_, _) | Columns.GroupedInts(_) | Columns.GroupedStrings(_) |
        Columns.GroupedLongs(_) | Columns.GroupedIntLongs(_) =>
      throw new IllegalStateException("columnar op expected int pairs")

  private[execution] def triplesOf(columns: Columns): Vector[ColumnBatch] = columns match
    case Columns.Triples(parts) if parts.nonEmpty => parts
    case Columns.Triples(_) =>
      throw new IllegalStateException("columnar triples have no partitions")
    case Columns.Ints(_) | Columns.Longs(_) | Columns.Floats(_) | Columns.Pairs(_) |
        Columns.LongPairs(_) | Columns.LongCounts(_) | Columns.CountSums(_) |
        Columns.LongCountSums(_) | Columns.StringCountSums(_) | Columns.LongTriples(_) |
        Columns.Strings(_) | Columns.Bools(_) | Columns.StringPairs(_) | Columns.StringTriples(_) |
        Columns.Outer(_, _) | Columns.GroupedInts(_) | Columns.GroupedStrings(_) |
        Columns.GroupedLongs(_) | Columns.GroupedIntLongs(_) =>
      throw new IllegalStateException("columnar op expected int triples")

  /**
   * Kinds an element filter or map accepts. A filter accepts booleans. A map does not: a boolean
   * project is refused before execution, and the map arm is the guard if one arrives anyway.
   */
  private def elementColumnList(includeBooleans: Boolean): String =
    if (includeBooleans) then "ints, longs, floats, booleans, or strings"
    else "ints, longs, floats, or strings"

  /**
   * Cuts each partition, visits every piece, and regroups one batch per input partition. An empty
   * `parts` returns unchanged and does not call the scheduler. Results keep the flatten order of
   * the cuts, which is what `regroup` depends on.
   */
  private def fanOut[A](
      parts: Vector[ColumnBatch],
  )(cuts: ColumnBatch => Vector[A])(fn: A => ColumnBatch): Vector[ColumnBatch] =
    if (parts.isEmpty) then parts
    else
      val cut = parts.map(cuts)
      val mapped =
        MorselScheduler.map(cut.flatten, PhysicalPlanner.parallelism)((_, piece) => fn(piece))
      regroup(cut.map(_.length), mapped)

  /**
   * One visit per morsel of the shared batch. The function owns its output. Regroup uses the same
   * per-part visit counts as the fan-out above.
   */
  private[execution] def onEachMorsel(
      parts: Vector[ColumnBatch],
  )(fn: Morsel => ColumnBatch): Vector[ColumnBatch] =
    fanOut(parts)(part => Morsels.of(part, PhysicalPlanner.batchSize))(fn)

  private[execution] def regroup(
      counts: Vector[Int],
      flat: Vector[ColumnBatch],
  ): Vector[ColumnBatch] =
    val seed: (Vector[ColumnBatch], Vector[ColumnBatch]) = (flat, Vector.empty[ColumnBatch])
    val (_, grouped) = counts.foldLeft(seed) { (state, count) =>
      val (rest, acc) = state
      val (group, tail) = rest.splitAt(count)
      (tail, acc :+ ColumnBatches.concat(group))
    }
    grouped

  private[execution] def longPairsOf(columns: Columns): Vector[ColumnBatch] = columns match
    case Columns.LongPairs(parts) if parts.nonEmpty => parts
    case Columns.LongPairs(_) =>
      throw new IllegalStateException("columnar long pairs have no partitions")
    case Columns.Ints(_) | Columns.Longs(_) | Columns.Floats(_) | Columns.Pairs(_) |
        Columns.LongCounts(_) | Columns.CountSums(_) | Columns.LongCountSums(_) |
        Columns.StringCountSums(_) | Columns.Triples(_) | Columns.LongTriples(_) |
        Columns.Strings(_) | Columns.Bools(_) | Columns.StringPairs(_) | Columns.StringTriples(_) |
        Columns.Outer(_, _) | Columns.GroupedInts(_) | Columns.GroupedStrings(_) |
        Columns.GroupedLongs(_) | Columns.GroupedIntLongs(_) =>
      throw new IllegalStateException("columnar op expected long pairs")

  // Named erasure boundary: the declared Float/Float or Double/Double function was checked
  // before this cast.
  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  private def floatProject(parts: Vector[ColumnBatch], mapper: Any)(
      visit: Vector[ColumnBatch] => (Morsel => ColumnBatch) => Vector[ColumnBatch],
  ): Columns =
    val float32 = parts.exists(_.schema.headOption.contains(LogicalType.Float32))
    if (float32) then
      val fn = mapper.asInstanceOf[Float => Float]
      Columns.Floats(
        visit(parts)(morsel =>
          Float32Kernel.project(morsel.batch, morsel.start, morsel.length, value => fn(value)),
        ),
      )
    else
      val fn = mapper.asInstanceOf[Double => Double]
      Columns.Floats(visit(parts) { morsel =>
        ColumnKernel.projectFloat64(
          morsel.batch,
          0,
          morsel.start,
          morsel.length,
          value => fn(value),
        )
      })

  private def float32Partitions(columns: Columns, op: PhysicalOp): Seq[Partition[?]] =
    val preserve = float32Deduped(op)
    float32Batches(columns).map(batch =>
      Partition(Float32Codec.decode(batch, batch.length, preserve)),
    )

  private def float32Prefix(columns: Columns, limit: Int, op: PhysicalOp): Seq[Any] =
    if (limit <= 0) then Seq.empty[Any]
    else
      val preserve = float32Deduped(op)
      val parts = float32Batches(columns)
      RunAction.takeChunks(
        limit,
        parts.iterator.map { batch => (remaining: Int) =>
          Float32Codec.decode(batch, remaining, preserve)
        },
      )

  private def float32Deduped(op: PhysicalOp): Boolean = op match
    case _: PhysicalOp.Dedupe => true
    case _ => false

  private def float32Batches(columns: Columns): Vector[ColumnBatch] =
    batchesOf(columns)
