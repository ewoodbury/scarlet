package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

/**
 * The typed `countByKey` route onto the SQL grouped-count operator.
 *
 * A typed count stores the group SQL writes for `count(*)` — the key column as the group key, the
 * classic `Sum`/`Min`/`Max` bundle over that key, and the kind unset — and the planner lowers it
 * to [[PhysicalOp.WideGroup]], the operator the SQL grouped count uses. [[Executor.compiled]]
 * compiles the group over an int or long pair stack into [[Executor.Piece.Pair]] steps over the
 * two columns, and [[RunColumns.foldPairGroup]] folds every stripe of every partition into the
 * group kernel's own key table ([[WideGroup.Keys]]) on the query's pool: the input is wrapped,
 * never copied, the tables merge, the merged groups emit once, and the emitted groups hash-split
 * by the key column with [[ColumnGroup.splitByKey]], the same bucket rule the SQL group uses. A
 * null key drops the row and a null value still counts, the kernel's rules; the count is the
 * group's row count, and the value column is never read. The kernel's output is
 * `[key, count, sum, min, max]`; the route keeps the key and the count and narrows the `Int64`
 * count to `Int32`, the two's-complement wrap the `countByKey` contract documents, so the
 * published [[Executor.Columns.Pairs]] and [[Executor.Columns.LongCounts]] are the shapes the
 * typed kernels publish and every decode path keeps working.
 *
 * The staged path — [[RunColumns.interpretAt]] writes the stack, then each chunk of batches fills
 * a key table through [[WideGroup.Keys.absorb]] — runs when the compiled route declines: an
 * uncovered stack (a whole-row filter, a project, a pipeline), fewer rows than the fused fold's
 * threshold, a spill estimate over the budget, or a partition the fold does not wrap. It follows
 * the same threshold the SQL fused group follows.
 */
private[execution] object CountByGroup:

  private val intPairFields: Vector[ColumnField] =
    Vector(ColumnField("key", ColumnKind.Int32), ColumnField("value", ColumnKind.Int32))

  private val longPairFields: Vector[ColumnField] =
    Vector(ColumnField("key", ColumnKind.Int64), ColumnField("value", ColumnKind.Int64))

  /**
   * True when `op` is a [[PhysicalOp.WideGroup]] over an int or long pair stack carrying the
   * classic count bundle on the key column — the shape the typed count lowers to. A count-sum
   * bundle on the value column is [[CountSumByGroup]]'s; a string pair, a triple, an int-long map,
   * and a join count are not. A SQL group has a wide child, so it is not either.
   */
  def decodes(op: PhysicalOp): Boolean = op match
    case PhysicalOp.WideGroup(child, 0, 0, None, None, None) => pairFields(child).isDefined
    case _ => false

  /**
   * True when `op` is a [[PhysicalOp.WideGroup]] over a long pair stack, whose key column
   * publishes as `Int64`. A `Column` over it reads its keys as [[PhysicalOp.Kind.Longs]].
   */
  def longKeyed(op: PhysicalOp): Boolean = op match
    case PhysicalOp.WideGroup(child, _, _, _, _, _) =>
      pairFields(child).exists(_.headOption.exists(_.kind == ColumnKind.Int64))
    case _ => false

  /**
   * The two fields of a pair stack: the key and the value. The pair family comes from
   * [[KindTable.pairArm]], which excludes int-long pairs, boxed sources, and grouped columns; a
   * pair scan carries the fields, and a pair `Filter`, `MapKey`, `MapValue`, `Project`, or
   * `IntLongMapValue` passes its child's fields through. Any other tree is [[scala.None]].
   */
  def pairFields(op: PhysicalOp): Option[Vector[ColumnField]] =
    KindTable.pairArm(op) match
      case Some(KindTable.PairArm.IntPairs) => treeFields(op, intPairFields)
      case Some(KindTable.PairArm.LongPairs) => treeFields(op, longPairFields)
      case _ => None

  /** The walk [[CountSumByGroup]] reuses for the widened family's own fields. */
  private[execution] def treeFields(
      op: PhysicalOp,
      fields: Vector[ColumnField],
  ): Option[Vector[ColumnField]] = op match
    case PhysicalOp.Scan(PhysicalOp.Kind.Pairs, _) |
        PhysicalOp.Scan(PhysicalOp.Kind.LongPairs, _) |
        PhysicalOp.Scan(PhysicalOp.Kind.StringPairs, _) =>
      Some(fields)
    case PhysicalOp.Filter(child, _, _) => treeFields(child, fields)
    case PhysicalOp.MapKey(child, _) => treeFields(child, fields)
    case PhysicalOp.MapValue(child, _) => treeFields(child, fields)
    case PhysicalOp.IntLongMapValue(child, _) => treeFields(child, fields)
    case PhysicalOp.Project(child, _) => treeFields(child, fields)
    case _ => None

  /**
   * Runs the group over the pair stack under it. The result is the published count batches: one
   * batch per shuffle bucket, `(Int32 key, Int32 count)` for an int pair and
   * `(Int64 key, Int32 count)` for a long pair. An empty input publishes `width` empty batches,
   * the shape [[com.ewoodbury.scarlet.columnar.internal.HashCountCore.byKey]] publishes.
   */
  def columns(
      group: PhysicalOp.WideGroup,
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Executor.Columns =
    val PhysicalOp.WideGroup(child, _, _, _, _, _) = group
    // Boundary guard: take refuses an aggregate, so a selector never reaches this arm.
    require(selectedPartition.isEmpty, "a partition selector cannot run an aggregate")
    val fields = pairFields(child).getOrElse {
      throw new IllegalStateException(
        s"count-by-group column is ${child.shape}, expected an int or long pair stack",
      )
    }
    val width = PhysicalPlanner.shuffleWidth
    val workers = PhysicalPlanner.parallelism
    val intArm = fields.headOption.exists(_.kind == ColumnKind.Int32)
    fused(group) match
      case Some(merged) =>
        val published = publish(merged, fields, width, workers, intArm)
        if intArm then Executor.Columns.Pairs(published)
        else Executor.Columns.LongCounts(published)
      case None =>
        RunColumns.interpretAt(child, selectedPartition, preserveAbsence, ordinals) match
          case Executor.Columns.Pairs(parts) =>
            Executor.Columns.Pairs(fold(parts, fields, width, workers, intArm = true))
          case Executor.Columns.LongPairs(parts) =>
            Executor.Columns.LongCounts(fold(parts, fields, width, workers, intArm = false))
          case other =>
            throw new IllegalStateException(s"count-by-group expected pair columns, found $other")

  /**
   * The compiled pair stack folded in the group kernel's own pass, or [[scala.None]] when the
   * compiled route does not cover the stack or the fold declines it: the staged path runs then.
   * [[CountSumByGroup]] reuses it.
   */
  private[execution] def fused(group: PhysicalOp.WideGroup): Option[ColumnBatch] =
    Executor
      .compiled(group)
      .flatMap(tree => RunColumns.foldPairGroup(tree, PhysicalPlanner.activeQueryContext))

  /**
   * The staged chunk fold: each chunk of the interpreted stack fills a fresh key table through
   * [[WideGroup.Keys.absorb]] on `measures`, run on the query's pool, the tables merge, and the
   * merged groups emit once.
   */
  private[execution] def chunkedEmit(
      parts: Vector[ColumnBatch],
      workers: Int,
      make: () => WideGroup.Keys,
      measures: Vector[Int],
  ): ColumnBatch =
    val perChunk = math.max(1, (parts.length + workers - 1) / workers)
    val tables = MorselScheduler.map(parts.grouped(perChunk).toVector, workers) { (_, chunk) =>
      val table = make()
      table.absorb(chunk, 0, measures)
      table
    }
    tables
      .reduceOption((acc, table) => acc.merge(table))
      .getOrElse(make())
      .emit()

  /**
   * The keys or values pick over this group: one column of the published pairs. Ordinal 0 is the
   * key — `Int32` on an int stack and `Int64` on a long stack — and ordinal 1 is the `Int32`
   * count. The result is [[Executor.Columns.Ints]] or [[Executor.Columns.Longs]], the kinds
   * [[com.ewoodbury.scarlet.execution.KindTable.kindOf]] gives a `Column` over this group.
   */
  def project(
      group: PhysicalOp.WideGroup,
      ordinal: Int,
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Executor.Columns =
    columns(group, selectedPartition, preserveAbsence, ordinals) match
      case Executor.Columns.Pairs(parts) =>
        Executor.Columns.Ints(parts.map(batch => ColumnBatches.takeColumn(batch, ordinal)))
      case Executor.Columns.LongCounts(parts) =>
        val taken = parts.map(batch => ColumnBatches.takeColumn(batch, ordinal))
        if ordinal == 0 then Executor.Columns.Longs(taken) else Executor.Columns.Ints(taken)
      case other =>
        throw new IllegalStateException(
          s"count-by-group projection expected pair counts, found $other",
        )

  /**
   * The staged path: chunks of the interpreted stack fill the group kernel's own key table with
   * [[WideGroup.Keys.absorb]], run on the query's pool, the tables merge, and the merged groups
   * emit once through [[publish]].
   */
  private def fold(
      parts: Vector[ColumnBatch],
      fields: Vector[ColumnField],
      width: Int,
      workers: Int,
      intArm: Boolean,
  ): Vector[ColumnBatch] =
    if parts.isEmpty then Vector.fill(width)(emptyCounts(intArm))
    else
      val keyKind = fields.headOption
        .map(_.kind)
        .getOrElse(if intArm then ColumnKind.Int32 else ColumnKind.Int64)
      publish(
        // Reserve the chunk tables before filling them; an empty input estimates zero.
        PhysicalPlanner.activeQueryContext.memory
          .withReservation(WideGroupSpill.retainedBytes(parts.map(_.length).sum, 2)) {
            chunkedEmit(parts, workers, () => new WideGroup.Keys(intArm, keyKind), Vector(0))
          },
        fields,
        width,
        workers,
        intArm,
      )

  /**
   * The kernel's `[key, count, sum, min, max]` output as the published `(key, Int32 count)` per
   * shuffle bucket: the sum, min, and max of the key column the bundle also computes are dropped,
   * the count narrows with the two's-complement `Long` to `Int` wrap, and the groups — not the
   * input — hash-split by the key column.
   */
  private def publish(
      merged: ColumnBatch,
      fields: Vector[ColumnField],
      width: Int,
      workers: Int,
      intArm: Boolean,
  ): Vector[ColumnBatch] =
    val narrowed = narrowCounts(merged, intArm)
    val out = Vector(
      ColumnField(
        "key",
        fields.headOption
          .map(_.kind)
          .getOrElse(if intArm then ColumnKind.Int32 else ColumnKind.Int64),
      ),
      ColumnField("count", ColumnKind.Int32),
    )
    GroupPublish.publish(narrowed, out, width, workers, emptyCounts(intArm))

  private def emptyCounts(intArm: Boolean): ColumnBatch =
    if intArm then ColumnBatches.emptyIntPairs else ColumnBatches.emptyLongCounts

  /**
   * The kernel's `[key, count, sum, min, max]` output as the published `(key, Int32 count)`. The
   * sum, min, and max of the key column the bundle also computes are dropped, and the narrowing is
   * the two's-complement `Long` to `Int` wrap; the key column is retained as it is.
   */
  private def narrowCounts(folded: ColumnBatch, intArm: Boolean): ColumnBatch =
    val length = folded.length
    val counts = ColumnHash.int64At(folded, 1)
    val narrowed = Array.tabulate(length)(row => counts.values(row).toInt)
    val countColumn = Int32Column.of(narrowed, Validity.allValid(length), length)
    if intArm then
      new ColumnBatch(
        Vector(LogicalType.Int32, LogicalType.Int32),
        Vector(ColumnHash.int32At(folded, 0), countColumn),
        length,
      )
    else
      new ColumnBatch(
        Vector(LogicalType.Int64, LogicalType.Int32),
        Vector(ColumnHash.int64At(folded, 0), countColumn),
        length,
      )
