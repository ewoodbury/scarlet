package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.*
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}
import com.ewoodbury.scarlet.execution.schema.Output

import Executor.Columns

/**
 * The typed `countSumByKey`, `countSumByLongKey`, `countSumByIntLongKey`, and
 * `countSumByStringKey` route onto the SQL grouped-count-and-sum operator.
 *
 * A typed count-sum stores the group SQL writes for `count(*), sum(v)` — the key column as the
 * group key, the classic `Sum`/`Min`/`Max` bundle over the value column, and the kind unset — and
 * the planner lowers it to [[PhysicalOp.WideGroup]], the operator the SQL grouped count and sum
 * run. [[Executor.compiled]] compiles the group over an int or long pair stack into
 * [[Executor.Piece.Pair]] steps over the two columns, and [[RunColumns.foldPairGroup]] folds every
 * stripe of every partition into the group kernel's own key table ([[WideGroup.Keys]]) on the
 * query's pool: the input is wrapped, never copied, the tables merge, the merged groups emit once,
 * and the emitted groups hash-split by the key column with [[Column Group.splitByKey]], the same
 * bucket rule the SQL group uses. A widened `(Int, Long)` stack has no compiled pair arm — the
 * int-long map is not a pair scan — and a `(String, Int)` stack has none either — the fused fold
 * covers owned int and long pair arrays only — so both run the staged path below, the same route
 * SQL's group runs. A null key drops the row; a null value is counted and not added, the kernel's
 * rules; a key whose values are all null still emits a row. The kernel's output is
 * `[key, count, sum, min, max]`; the route keeps the key — `Int32` for an int or int-long pair,
 * `Int64` for a long pair, the dictionary string column for a string pair — the `Int64` count, and
 * the `Int64` sum, 64-bit wide end to end for the int-long and string families — the sum's nulls
 * become the zero the `countSumByKey`, `countSumByLongKey`, `countSumByIntLongKey`, and
 * `countSumByStringKey` contracts document — and publishes the [[Executor.Columns.CountSums]],
 * [[Executor.Columns.LongCountSums]], or [[Executor.Columns.StringCountSums]] the typed kernels
 * published, so every decode path keeps working.
 *
 * The staged path runs when the compiled route declines: an uncovered stack (a whole-row filter, a
 * second map, a pipeline, an int-long map, a string stack), fewer rows than the fused fold's
 * threshold, a spill estimate over the budget, or a partition the fold does not wrap. The int and
 * long staged path — [[RunColumns.interpretAt]] writes the stack, then each chunk of batches fills
 * a key table through [[WideGroup.Keys.absorb]] on the value column — follows the same threshold
 * the SQL fused group follows. The string staged path — the interpreted stack hash-splits by the
 * key column with [[Column Group.splitByKey]], the same floorMod rule the typed string kernel's
 * exchange used, then each bucket folds through [[WideGroup.aggregate]], the SQL group's own entry
 * — needs no second split: the buckets are already partitioned by the key.
 */
private[execution] object CountSumByGroup:

  private val intLongPairFields: Vector[ColumnField] =
    Vector(ColumnField("key", ColumnKind.Int32), ColumnField("value", ColumnKind.Int64))

  private val stringPairFields: Vector[ColumnField] =
    Vector(ColumnField("key", ColumnKind.Utf8), ColumnField("value", ColumnKind.Int32))

  /**
   * The two fields of the pair stack this bridge covers: the int and long families through
   * [[CountByGroup.pairFields]], the widened `(Int, Long)` family — an int-pair scan under an
   * [[PhysicalOp.IntLongMapValue]], with filters and maps above it — whose fields
   * [[KindTable.known]] reports as [[Output.IntLongPairs]], and the `(String, Int)` family — a
   * string-pair scan with filters and maps above it — whose pair arm [[KindTable.pairArm]] reports
   * as [[KindTable.PairArm.StringPairs]]. A count bundle on the key column is [[CountByGroup]]'s
   * and never resolves here.
   */
  def pairFields(op: PhysicalOp): Option[Vector[ColumnField]] =
    CountByGroup
      .pairFields(op)
      .orElse(
        KindTable.known(op) match
          case _: Output.IntLongPairs => CountByGroup.treeFields(op, intLongPairFields)
          case _ => None,
      )
      .orElse(
        KindTable.pairArm(op) match
          case Some(KindTable.PairArm.StringPairs) => CountByGroup.treeFields(op, stringPairFields)
          case _ => None,
      )

  /**
   * True when `op` is a [[PhysicalOp.WideGroup]] over an int, long, int-long, or string pair stack
   * whose classic bundle sits on the value column — the shape the typed count-sums lower to. The
   * count bundle on the key column is [[CountByGroup]]'s, and a SQL group has a wide child, so
   * neither is this.
   */
  def decodes(op: PhysicalOp): Boolean = op match
    case PhysicalOp.WideGroup(child, 0, 1, None, None, None) =>
      pairFields(child)
        .exists(
          _.headOption
            .exists(field =>
              field.kind == ColumnKind.Int32 || field.kind == ColumnKind.Int64 ||
                field.kind == ColumnKind.Utf8,
            ),
        )
    case _ => false

  /**
   * Runs the group over the pair stack under it. The result is the published count-sum batches:
   * one batch per shuffle bucket, `(Int32 key, Int64 count, Int64 sum)` for an int or int-long
   * pair, `(Int64 key, Int64 count, Int64 sum)` for a long pair, and `(Utf8Dict key, Int64 count,
   * Int64 sum)` for a string pair. An empty input publishes `width` empty batches, the shape the
   * typed kernels published.
   */
  def columns(
      group: PhysicalOp.WideGroup,
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Executor.Columns =
    // Boundary guard: take refuses an aggregate, so a selector never reaches this arm.
    require(selectedPartition.isEmpty, "a partition selector cannot run an aggregate")
    val fields = pairFields(group.child).getOrElse {
      throw new IllegalStateException(
        s"count-sum-by-group column is ${group.child.shape}, " +
          "expected an int, long, int-long, or string pair stack",
      )
    }
    val longKey = fields.head.kind == ColumnKind.Int64
    val width = PhysicalPlanner.shuffleWidth
    val workers = PhysicalPlanner.parallelism
    fused(group) match
      case Some(merged) =>
        val published = publish(merged, width, workers, longKey)
        if longKey then Columns.LongCountSums(published) else Columns.CountSums(published)
      case None =>
        RunColumns.interpretAt(group.child, selectedPartition, preserveAbsence, ordinals) match
          case Executor.Columns.Pairs(parts) =>
            Columns.CountSums(fold(parts, fields, width, workers))
          case Executor.Columns.LongPairs(parts) =>
            Columns.LongCountSums(fold(parts, fields, width, workers))
          case Executor.Columns.StringPairs(parts) =>
            Columns.StringCountSums(foldStrings(parts, fields, width, workers))
          case other =>
            throw new IllegalStateException(
              s"count-sum-by-group expected pair columns, found $other",
            )

  /**
   * The compiled pair stack folded in the group kernel's own pass, or [[scala.None]] when the
   * compiled route does not cover the stack or the fold declines it: the staged path runs then.
   */
  private def fused(group: PhysicalOp.WideGroup): Option[ColumnBatch] =
    Executor
      .compiled(group)
      .flatMap(tree => RunColumns.foldPairGroup(tree, PhysicalPlanner.activeQueryContext))

  /**
   * The staged path: chunks of the interpreted stack fill the group kernel's own key table with
   * [[WideGroup.Keys.absorb]] on the value column, run on the query's pool, the tables merge, and
   * the merged groups emit once through [[publish]]. The key table reads an `Int32` key column as
   * ints and an `Int64` key column as longs; the measure side reads the value column at its own
   * width, so an int-long stack's `Int64` values sum at full width under an `Int32` key.
   */
  private def fold(
      parts: Vector[ColumnBatch],
      fields: Vector[ColumnField],
      width: Int,
      workers: Int,
  ): Vector[ColumnBatch] =
    val longKey = fields.head.kind == ColumnKind.Int64
    val measureKind = fields(1).kind
    val empty =
      if longKey then ColumnBatches.emptyLongCountSums else ColumnBatches.emptyCountSums
    if parts.isEmpty then Vector.fill(width)(empty)
    else
      val perChunk = math.max(1, (parts.length + workers - 1) / workers)
      val tables = MorselScheduler.map(parts.grouped(perChunk).toVector, workers) { (_, chunk) =>
        val table = new WideGroup.Keys(!longKey, measureKind)
        table.absorb(chunk, 0, Vector(1))
        table
      }
      publish(
        tables.reduce((acc, table) => acc.merge(table)).emit(),
        width,
        workers,
        longKey,
      )

  /**
   * The string staged path: the interpreted stack hash-splits by the key column with
   * [[ColumnGroup.splitByKey]] — the same floorMod rule the typed string kernel's exchange used —
   * then each bucket folds through [[WideGroup.aggregate]], the SQL group's own entry. The buckets
   * are already partitioned by the key, so the groups need no second split: every group of a
   * bucket hashes into that bucket's slot, and the kernel drops a null key before it can land
   * anywhere. An empty input publishes `width` empty batches, the shape the typed kernel
   * published.
   */
  private def foldStrings(
      parts: Vector[ColumnBatch],
      fields: Vector[ColumnField],
      width: Int,
      workers: Int,
  ): Vector[ColumnBatch] =
    if parts.isEmpty then Vector.fill(width)(ColumnBatches.emptyStringCountSums)
    else
      val split = ColumnGroup.splitByKey(parts, fields, 0, width, workers)
      val folded = MorselScheduler.map(split, workers) { (_, bucket) =>
        if bucket.length == 0 then ColumnBatches.emptyStringCountSums
        else trimStrings(WideGroup.aggregate(Seq(bucket), fields, 0, 1, None, None, None)._2)
      }
      (0 until width)
        .map(index => folded.lift(index).getOrElse(ColumnBatches.emptyStringCountSums))
        .toVector

  /**
   * The kernel's `[key, count, sum, min, max]` output as the published `(key, count, sum)` per
   * shuffle bucket: the key column stays the kernel's own dictionary column, zero-copy, the min
   * and max of the value column the bundle also computes are dropped, and the sum's nulls — a key
   * whose values were all null — become the zero the contract documents.
   */
  private def trimStrings(merged: ColumnBatch): ColumnBatch =
    val length = merged.length
    val sums = ColumnHash.int64At(merged, 2)
    val sumValues = Array.tabulate(length) { row =>
      if sums.validity.isValid(row) then sums.values(row) else 0L
    }
    new ColumnBatch(
      Vector(LogicalType.Utf8Dict, LogicalType.Int64, LogicalType.Int64),
      Vector(
        merged.columns(0),
        ColumnHash.int64At(merged, 1),
        Int64Column.of(sumValues, Validity.allValid(length), length),
      ),
      length,
    )

  /**
   * The kernel's `[key, count, sum, min, max]` output as the published `(key, count, sum)` per
   * shuffle bucket: the min and max of the value column the bundle also computes are dropped, the
   * sum's nulls — a key whose values were all null — become the zero the contract documents, and
   * the groups — not the input — hash-split by the key column.
   */
  private def publish(
      merged: ColumnBatch,
      width: Int,
      workers: Int,
      longKey: Boolean,
  ): Vector[ColumnBatch] =
    val length = merged.length
    val sums = ColumnHash.int64At(merged, 2)
    val sumValues = Array.tabulate(length) { row =>
      if sums.validity.isValid(row) then sums.values(row) else 0L
    }
    val keyColumn: Column =
      if longKey then ColumnHash.int64At(merged, 0) else ColumnHash.int32At(merged, 0)
    val trimmed = new ColumnBatch(
      Vector(
        if longKey then LogicalType.Int64 else LogicalType.Int32,
        LogicalType.Int64,
        LogicalType.Int64,
      ),
      Vector(
        keyColumn,
        ColumnHash.int64At(merged, 1),
        Int64Column.of(sumValues, Validity.allValid(length), length),
      ),
      length,
    )
    val out = Vector(
      ColumnField("key", if longKey then ColumnKind.Int64 else ColumnKind.Int32),
      ColumnField("count", ColumnKind.Int64),
      ColumnField("sum", ColumnKind.Int64),
    )
    val split =
      if length == 0 then Vector.empty[ColumnBatch]
      else ColumnGroup.splitByKey(Vector(trimmed), out, 0, width, workers)
    val empty =
      if longKey then ColumnBatches.emptyLongCountSums else ColumnBatches.emptyCountSums
    (0 until width)
      .map(index => split.lift(index).getOrElse(empty))
      .toVector
