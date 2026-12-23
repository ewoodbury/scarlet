package com.ewoodbury.scarlet.columnar.internal

import scala.collection.mutable.{ArrayBuffer, LinkedHashMap}

/**
 * Spills one post-exchange int `groupByKey` bucket that does not fit in its budget.
 *
 * Estimate: the [[GroupTable]] [[GroupByKey]] allocates (4-byte key plus occupancy, slot, group,
 * and count). Zero rows allocate nothing. Spill off does not throw [[ClosedKernelRefusal]]:
 * `groupByKey` is outside the closed kernel. Shared spill, null-key, and refusal policy:
 * `docs/SPILL-AND-NULLS.md`.
 */
@SuppressWarnings(Array("org.wartremover.warts.MutableDataStructures"))
private[scarlet] object GroupByKeySpill extends GroupByKeySpillCore[Int, Int, GroupedIntBatch]:

  /**
   * Estimated bytes of the int group table for `rows` input rows.
   *
   * [[ColumnHash.tableSize]] sizes the table from the row count, so repeated keys are still
   * charged as their own slots. The published key and value arrays are not included. Zero rows
   * publish an empty batch and allocate nothing, so the estimate is zero.
   */
  private[scarlet] def inputRowBytes(rows: Long): Long =
    if (rows <= 0L) then 0L
    else
      val capped = if (rows > Int.MaxValue.toLong) Int.MaxValue else rows.toInt
      val slots = ColumnHash.tableSize(capped).toLong
      slots * (4L + 1L + 4L + 4L + 4L)

  protected def estimate(batch: ColumnBatch): Long = inputRowBytes(batch.length.toLong)
  protected def prepare(morsel: ColumnBatch): ColumnBatch = morsel
  protected def group(batch: ColumnBatch): GroupedIntBatch = GroupByKey.group(batch)
  protected def emptyGroups: GroupedIntBatch = GroupedIntBatch.empty
  protected def valueColumn(bucket: ColumnBatch): Column = ColumnHash.int32At(bucket, 1)
  protected def groupCount(grouped: GroupedIntBatch): Int = grouped.groups
  protected def offsetsOf(grouped: GroupedIntBatch): Array[Int] = grouped.offsets
  protected def keyAt(grouped: GroupedIntBatch, group: Int): Int = grouped.keys.values(group)
  protected def valueAt(grouped: GroupedIntBatch, row: Int): Int = grouped.values(row)

  protected def publish(
      order: LinkedHashMap[Int, ArrayBuffer[Int]],
      offsets: Array[Int],
  ): GroupedIntBatch =
    val groups = order.size
    val keys = new Array[Int](groups)
    val values = new Array[Int](offsets(groups))
    fill(order, offsets)((group, key) => keys(group) = key, (row, value) => values(row) = value)
    GroupedIntBatch(
      Int32Column.of(keys, Validity.allValid(groups), groups),
      offsets,
      values,
      Validity.allValid(values.length),
    )
