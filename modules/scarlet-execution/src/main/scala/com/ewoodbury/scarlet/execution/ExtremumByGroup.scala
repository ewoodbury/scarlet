package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.Measure
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

import Executor.Columns

/**
 * The typed `minByKey` and `maxByKey` route onto the SQL list-group operator.
 *
 * A typed min or max stores the group SQL writes for a grouped min or max — the key column as the
 * group key, one [[Measure.Min]] or [[Measure.Max]] over the value column, and the kind unset —
 * and the planner lowers it to [[PhysicalOp.WideGroupList]], the operator the SQL grouped min and
 * max use. The bridge folds the int pair stack with the kernel the SQL list group runs —
 * [[WideGroup.listed]], the columnar fold, or [[WideGroupList.aggregate]], the cell fold — and
 * publishes the typed contract: a null key folds into a null group in the kernel and is dropped
 * here, a null value is skipped by the kernel, and a key whose values are all null has a null
 * measure and emits no row, so the rows whose measure is null are dropped here. The kernel's
 * output is `[key, count, measure]`; the route keeps the key and the measure, and the emitted
 * groups — not the input — hash-split by the key column with [[ColumnGroup.splitByKey]], the same
 * bucket rule the SQL group uses. The published [[Executor.Columns.Pairs]] are the
 * `(Int32 key, Int32 measure)` shapes the typed kernels publish and every decode path keeps
 * working.
 */
private[execution] object ExtremumByGroup:

  private val pairFieldsOut: Vector[ColumnField] =
    Vector(ColumnField("key", ColumnKind.Int32), ColumnField("value", ColumnKind.Int32))

  /**
   * True when `op` is a [[PhysicalOp.WideGroupList]] over an int pair stack with the single
   * measure the typed extrema lower: the key column `[0]` and one [[Measure.Min]] or
   * [[Measure.Max]] over the value column. A long pair, a string key, a classic bundle, and a SQL
   * group over wide columns are not.
   */
  def decodes(op: PhysicalOp): Boolean = op match
    case PhysicalOp.WideGroupList(child, keys, measures) =>
      keys == Vector(0) && measures.sizeIs == 1 && measures.headOption.exists(extremum) &&
      CountByGroup.pairFields(child).exists(_.headOption.exists(_.kind == ColumnKind.Int32))
    case _ => false

  private def extremum(measure: Measure): Boolean = measure match
    case _: Measure.Min | _: Measure.Max => true
    case _ => false

  /**
   * Runs the list group over the pair stack under it. The result is the published extrema: one
   * `(Int32 key, Int32 measure)` batch per shuffle bucket, first-seen order inside a bucket. An
   * empty input publishes `width` empty pair batches.
   */
  def columns(
      group: PhysicalOp.WideGroupList,
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Executor.Columns =
    val PhysicalOp.WideGroupList(child, _, measures) = group
    // Boundary guard: take refuses an aggregate, so a selector never reaches this arm.
    require(selectedPartition.isEmpty, "a partition selector cannot run an aggregate")
    CountByGroup.pairFields(child) match
      case Some(fields) if fields.headOption.exists(_.kind == ColumnKind.Int32) =>
        RunColumns.interpretAt(child, selectedPartition, preserveAbsence, ordinals) match
          case Columns.Pairs(parts) =>
            // Reserve the list group's key table before folding; an empty input estimates zero.
            val estimate = WideGroupSpill.retainedBytes(parts.map(_.length).sum, 2)
            val folded = PhysicalPlanner.activeQueryContext.memory
              .withReservation(estimate) {
                WideGroup
                  .listed(parts, pairFieldsOut, Vector(0), measures)
                  .getOrElse(WideGroupList.aggregate(parts, pairFieldsOut, Vector(0), measures))
                  ._2
              }
            Columns.Pairs(publish(folded))
          case other =>
            throw new IllegalStateException(
              s"extremum-by-group expected pair columns, found $other",
            )
      case _ =>
        throw new IllegalStateException(
          s"extremum-by-group column is not an int pair stack: $group",
        )

  /**
   * The kernel's `[key, count, measure]` output as the published `(key, measure)` per shuffle
   * bucket: the count is dropped, the rows whose measure is null are dropped with it — a key whose
   * values are all null emits no row — and the groups hash-split by the key column. The key and
   * measure columns are wrapped as they are when no row drops, and compacted once when some do;
   * the output is one row per distinct key, never the input.
   */
  private def publish(folded: ColumnBatch): Vector[ColumnBatch] =
    val width = PhysicalPlanner.shuffleWidth
    val par = PhysicalPlanner.parallelism
    val pairs =
      if folded.length == 0 then ColumnBatches.emptyIntPairs
      else
        val keys = ColumnHash.int32At(folded, 0)
        val measure = ColumnHash.int32At(folded, 2)
        val dropped =
          (0 until folded.length).count(row =>
            !keys.validity.isValid(row) || !measure.validity.isValid(row),
          )
        if dropped == 0 then
          new ColumnBatch(
            Vector(LogicalType.Int32, LogicalType.Int32),
            Vector(keys, measure),
            folded.length,
          )
        else compact(keys, measure, folded.length - dropped)
    GroupPublish.publish(pairs, pairFieldsOut, width, par, ColumnBatches.emptyIntPairs)

  /** The rows with a present measure and a present key, as a pair batch of fresh columns. */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def compact(keys: Int32Column, measure: Int32Column, kept: Int): ColumnBatch =
    val keyValues = Array.ofDim[Int](kept)
    val measureValues = Array.ofDim[Int](kept)
    var row = 0
    var at = 0
    while row < keys.length do
      if keys.validity.isValid(row) && measure.validity.isValid(row) then
        keyValues(at) = keys.values(row)
        measureValues(at) = measure.values(row)
        at += 1
      row += 1
    val validity = Validity.allValid(kept)
    new ColumnBatch(
      Vector(LogicalType.Int32, LogicalType.Int32),
      Vector(
        Int32Column.of(keyValues, validity, kept),
        Int32Column.of(measureValues, validity, kept),
      ),
      kept,
    )
