package com.ewoodbury.scarlet.columnar.internal

import scala.collection.mutable.{ArrayBuffer, LinkedHashMap}

/**
 * Spills one post-exchange string `groupByKey` bucket that does not fit in its budget.
 *
 * Estimate: the int code table plus `dictionaryEntries * 8` and the UTF-8 payload, including
 * unused entries. A null key is an empty slot, not a dictionary entry. Each spilled morsel passes
 * through [[ColumnBatches.compactDictionaries]] before it is measured and written. Spill off does
 * not throw [[ClosedKernelRefusal]]. Shared spill, null-key, and refusal policy:
 * `docs/SPILL-AND-NULLS.md`.
 */
@SuppressWarnings(Array("org.wartremover.warts.MutableDataStructures"))
private[scarlet] object StringGroupByKeySpill
    extends GroupByKeySpillCore[String, Int, GroupedStringBatch]:

  /**
   * Estimated bytes of the string group table for this batch.
   *
   * The open-addressed table is charged at [[ColumnHash.tableSize]] of the row count. Each slot is
   * a 4-byte code, an occupancy byte, a slot index, a group index, and a count. The dictionary
   * term is `entries * 8` plus the UTF-8 payload, including an entry no row uses. Zero rows
   * publish an empty batch and allocate nothing, so the estimate is zero and the dictionary is not
   * added.
   */
  private[scarlet] def inputRowBytes(batch: ColumnBatch): Long =
    val rows = batch.length.toLong
    if (rows <= 0L) then 0L
    else
      val capped = if (rows > Int.MaxValue.toLong) Int.MaxValue else rows.toInt
      val slots = ColumnHash.tableSize(capped).toLong
      slots * (4L + 1L + 4L + 4L + 4L) + StringHashCount.dictionaryEntries(batch).toLong * 8L +
        StringHashCount.dictionaryBytes(batch)

  protected def estimate(batch: ColumnBatch): Long = inputRowBytes(batch)
  protected def prepare(morsel: ColumnBatch): ColumnBatch =
    ColumnBatches.compactDictionaries(morsel)
  protected def group(batch: ColumnBatch): GroupedStringBatch = GroupByKey.groupStrings(batch)
  protected def emptyGroups: GroupedStringBatch = GroupedStringBatch.empty
  protected def valueColumn(bucket: ColumnBatch): Column = ColumnHash.int32At(bucket, 1)
  protected def groupCount(grouped: GroupedStringBatch): Int = grouped.groups
  protected def offsetsOf(grouped: GroupedStringBatch): Array[Int] = grouped.offsets
  protected def keyAt(grouped: GroupedStringBatch, group: Int): String =
    grouped.keys.dictionary(grouped.keys.codes(group))
  protected def valueAt(grouped: GroupedStringBatch, row: Int): Int = grouped.values(row)

  /**
   * Match is string equality, so two dictionaries can merge. `""` matches `""`. `"é"` does not
   * match `"e\u0301"`. Each merged group is its own dictionary entry.
   */
  protected def publish(
      order: LinkedHashMap[String, ArrayBuffer[Int]],
      offsets: Array[Int],
  ): GroupedStringBatch =
    val groups = order.size
    val dictionary = new Array[String](groups)
    val codes = new Array[Int](groups)
    val values = new Array[Int](offsets(groups))
    fill(order, offsets)(
      { (group, key) =>
        dictionary(group) = key
        codes(group) = group
      },
      (row, value) => values(row) = value,
    )
    GroupedStringBatch(
      DictUtf8Column.of(
        dictionary,
        codes,
        Validity.allValid(groups),
        groups,
      ),
      offsets,
      values,
      Validity.allValid(values.length),
    )
