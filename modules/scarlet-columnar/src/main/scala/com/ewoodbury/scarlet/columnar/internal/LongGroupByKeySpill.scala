package com.ewoodbury.scarlet.columnar.internal

import scala.collection.mutable.{ArrayBuffer, LinkedHashMap}

/**
 * Spills one post-exchange long `groupByKey` bucket that does not fit in its budget.
 *
 * Estimate: the long group table (8-byte keys, not [[GroupByKeySpill.inputRowBytes]]). Spill off
 * does not throw [[ClosedKernelRefusal]]. Shared spill, null-key, and refusal policy:
 * `docs/SPILL-AND-NULLS.md`.
 */
@SuppressWarnings(Array("org.wartremover.warts.MutableDataStructures"))
private[scarlet] object LongGroupByKeySpill
    extends GroupByKeySpillCore[Long, Long, GroupedLongBatch]:

  /**
   * Estimated bytes of the long group table for `rows` input rows.
   *
   * The key in each slot is 8 bytes. Repeated keys are still charged as their own slots, because
   * the table is sized from the row count. The published arrays are not included. Zero rows
   * publish an empty batch and allocate nothing, so the estimate is zero.
   */
  private[scarlet] def inputRowBytes(rows: Long): Long =
    if (rows <= 0L) then 0L
    else
      val capped = if (rows > Int.MaxValue.toLong) Int.MaxValue else rows.toInt
      val slots = ColumnHash.tableSize(capped).toLong
      slots * (8L + 1L + 4L + 4L + 4L)

  protected def estimate(batch: ColumnBatch): Long = inputRowBytes(batch.length.toLong)
  protected def prepare(morsel: ColumnBatch): ColumnBatch = morsel
  protected def group(batch: ColumnBatch): GroupedLongBatch = GroupByKey.groupLongs(batch)
  protected def emptyGroups: GroupedLongBatch = GroupedLongBatch.empty
  protected def valueColumn(bucket: ColumnBatch): Column = ColumnHash.int64At(bucket, 1)
  protected def groupCount(grouped: GroupedLongBatch): Int = grouped.groups
  protected def offsetsOf(grouped: GroupedLongBatch): Array[Int] = grouped.offsets
  protected def keyAt(grouped: GroupedLongBatch, group: Int): Long = grouped.keys.values(group)
  protected def valueAt(grouped: GroupedLongBatch, row: Int): Long = grouped.values(row)

  /** Equality is `Long` equality. */
  protected def publish(
      order: LinkedHashMap[Long, ArrayBuffer[Long]],
      offsets: Array[Int],
  ): GroupedLongBatch =
    val groups = order.size
    val keys = new Array[Long](groups)
    val values = new Array[Long](offsets(groups))
    fill(order, offsets)((group, key) => keys(group) = key, (row, value) => values(row) = value)
    GroupedLongBatch(
      Int64Column.of(keys, Validity.allValid(groups), groups),
      offsets,
      values,
      Validity.allValid(values.length),
    )
