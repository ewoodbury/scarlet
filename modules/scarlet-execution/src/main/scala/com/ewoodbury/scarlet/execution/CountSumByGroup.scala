package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.*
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
 * and the emitted groups hash-split by the key column with [[ColumnGroup.splitByKey]], the same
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
 * publish, so every decode path keeps working.
 *
 * The staged path runs when the compiled route declines: an uncovered stack (a whole-row filter, a
 * second map, a pipeline, an int-long map, a string stack), fewer rows than the fused fold's
 * threshold, a spill estimate over the budget, or a partition the fold does not wrap. The int and
 * long staged path — [[RunColumns.interpretAt]] writes the stack, then each chunk of batches fills
 * a key table through [[WideGroup.Keys.absorb]] on the value column — follows the same threshold
 * the SQL fused group follows. The string staged path — each input batch partially aggregates
 * through [[WideGroup.Keys.absorb]] over its own dictionary codes,
 * [[HashExchange.partitionAllUtf8]] hash-splits the partials by the key column with the same
 * floorMod rule the typed string kernel's exchange used and its concatenation remaps the unlike
 * dictionaries, then each bucket merges its partial counts and sums by code with
 * [[HashAggregate.sumInt64]] — needs no second split: the buckets are already partitioned by the
 * key, and the exchange carries partials, not rows.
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
   * typed kernels publish.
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
    val longKey = fields.headOption.exists(_.kind == ColumnKind.Int64)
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
            Columns.StringCountSums(foldStrings(parts, width, workers))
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
    val longKey = fields.headOption.exists(_.kind == ColumnKind.Int64)
    val measureKind = fields.lift(1).map(_.kind).getOrElse(ColumnKind.Int32)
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
        tables
          .reduceOption((acc, table) => acc.merge(table))
          .getOrElse(new WideGroup.Keys(!longKey, measureKind))
          .emit(),
        width,
        workers,
        longKey,
      )

  /**
   * The string staged path: each input batch partially aggregates through
   * [[WideGroup.Keys.absorb]] over its own dictionary codes — the int-keyed table, whose keys the
   * codes index directly, not the string-keyed table that hashes and compares — and the emitted
   * codes re-wrap as the batch's own dictionary, so a partial is
   * `(Utf8Dict key, Int64 count, Int64 sum)` with no rows behind it.
   * [[HashExchange.partitionAllUtf8]] hash-splits the partials by the key column with the same
   * floorMod rule the typed string kernel's exchange used, and its concatenation remaps the unlike
   * dictionaries. Each bucket then merges its partial counts and sums by code with two
   * [[HashAggregate.sumInt64]] passes — one over the count column, one over the sum column — the
   * merge [[HashAggregate]]'s own documentation names for a batch of partial counts or partial
   * sums; both passes read the same key column, so their first-seen orders align row for row. The
   * exchange carries partials, not rows: a repeated-key input shuffles one partial per batch per
   * key, not one row per input row. An empty input publishes `width` empty batches, the shape the
   * typed kernel publishes.
   */
  private def foldStrings(
      parts: Vector[ColumnBatch],
      width: Int,
      workers: Int,
  ): Vector[ColumnBatch] =
    if parts.isEmpty then Vector.fill(width)(ColumnBatches.emptyStringCountSums)
    else
      val partials = MorselScheduler.map(parts, workers) { (_, part) =>
        partialStrings(part)
      }
      val buckets = HashExchange.partitionAllUtf8(partials, 0, width, workers)
      val merged = MorselScheduler.map(buckets, workers) { (_, bucket) =>
        if bucket.length == 0 then ColumnBatches.emptyStringCountSums
        else trimStrings(mergeStrings(bucket))
      }
      (0 until width)
        .map(index => merged.lift(index).getOrElse(ColumnBatches.emptyStringCountSums))
        .toVector

  /**
   * One batch's partial: the key column's dictionary codes as the int-keyed table's keys and the
   * batch's own value column as the measure, then the emitted codes re-wrapped as the batch's
   * dictionary. A null key never reaches a slot and a null value counts without adding — the
   * table's own rules are the contract's rules.
   */
  private def partialStrings(part: ColumnBatch): ColumnBatch =
    val dict = dictAt(part, 0)
    val codes = Int32Column.of(dict.codes, dict.validity, dict.length)
    // Codes are keys here, so a null key must drop: a null slot would emit as code 0 and merge
    // into whatever string the dictionary holds there.
    val table = new WideGroup.Keys(
      true,
      Vector(ColumnKind.Int32),
      false,
      None,
      minOnly = false,
      keepNullKeys = false,
    )
    table.absorb(
      Seq(
        new ColumnBatch(
          Vector(LogicalType.Int32, LogicalType.Int32),
          Vector(codes, columnAt(part, 1)),
          dict.length,
        ),
      ),
      0,
      Vector(1),
    )
    val emitted = table.emit()
    val rows = emitted.length
    val emittedKeys = ColumnHash.int32At(emitted, 0)
    stringCountSums(
      DictUtf8Column.of(dict.dictionary, emittedKeys.values, Validity.allValid(rows), rows),
      columnAt(emitted, 1),
      columnAt(emitted, 2),
      rows,
    )

  /**
   * One bucket's merge: the bucket dictionary's codes as keys, then one [[HashAggregate.sumInt64]]
   * pass per partial column. The count column is fully present; the sum column carries a null per
   * all-null key, and `sumInt64` keeps an unseen sum null for [[trimStrings]] to zero. Both passes
   * emit in the key column's first-seen order, so the two result columns align row for row.
   */
  private def mergeStrings(bucket: ColumnBatch): ColumnBatch =
    val dict = dictAt(bucket, 0)
    val codes = Int32Column.of(dict.codes, dict.validity, dict.length)
    val partials = new ColumnBatch(
      Vector(LogicalType.Int32, LogicalType.Int64, LogicalType.Int64),
      Vector(codes, columnAt(bucket, 1), columnAt(bucket, 2)),
      dict.length,
    )
    val counts = HashAggregate.sumInt64(partials, 0, 1)
    val sums = HashAggregate.sumInt64(partials, 0, 2)
    val rows = counts.length
    val mergedKeys = ColumnHash.int32At(counts, 0)
    stringCountSums(
      DictUtf8Column.of(dict.dictionary, mergedKeys.values, Validity.allValid(rows), rows),
      columnAt(counts, 1),
      columnAt(sums, 1),
      rows,
    )

  private def columnAt(batch: ColumnBatch, ordinal: Int): Column =
    batch.columns.lift(ordinal).getOrElse {
      throw new IllegalStateException(
        s"string count-sum column $ordinal outside width ${batch.columns.size}",
      )
    }

  private def dictAt(batch: ColumnBatch, ordinal: Int): DictUtf8Column =
    columnAt(batch, ordinal) match
      case column: DictUtf8Column => column
      case other =>
        throw new IllegalStateException(
          s"string count-sum key column $ordinal is ${other.logicalType}, expected Utf8Dict",
        )

  private def stringCountSums(
      keys: DictUtf8Column,
      counts: Column,
      sums: Column,
      rows: Int,
  ): ColumnBatch =
    new ColumnBatch(
      Vector(LogicalType.Utf8Dict, LogicalType.Int64, LogicalType.Int64),
      Vector(keys, counts, sums),
      rows,
    )

  /**
   * The merged `(key, count, sum)` as the published triple per shuffle bucket: the key column
   * stays the bucket's own dictionary column, zero-copy, and the sum's nulls — a key whose values
   * were all null — become the zero the contract documents.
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
        columnAt(merged, 0),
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
