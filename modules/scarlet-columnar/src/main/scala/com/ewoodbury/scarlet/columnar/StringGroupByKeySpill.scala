package com.ewoodbury.scarlet.columnar

import java.nio.charset.StandardCharsets

import scala.collection.mutable.{ArrayBuffer, LinkedHashMap}

import com.ewoodbury.scarlet.core.ScarletConf

/**
 * Spills one post-exchange string `groupByKey` bucket that does not fit in its budget.
 *
 * Estimate: the int code table plus `dictionaryEntries * 8` and the UTF-8 payload, including
 * unused entries. A null key is an empty slot, not a dictionary entry. Each spilled morsel passes
 * through [[ColumnBatches.compactDictionaries]] before it is measured and written. Spill off does
 * not throw [[ClosedKernelRefusal]]. Shared spill, null-key, and refusal policy:
 * `docs/SPILL-AND-NULLS.md`.
 */

@SuppressWarnings(
  Array(
    "org.wartremover.warts.Var",
    "org.wartremover.warts.MutableDataStructures",
  ),
)
private[scarlet] object StringGroupByKeySpill:

  private val core = new GroupByKeySpillCore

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
      val keys = utf8At(batch)
      slots * (4L + 1L + 4L + 4L + 4L) + keys.dictionary.length.toLong * 8L +
        utf8Payload(keys.dictionary)

  /** True when spill is on and this bucket's estimate is strictly above the budget. */
  private[scarlet] def exceeds(bucket: ColumnBatch, conf: ScarletConf): Boolean =
    conf.spillEnabled && inputRowBytes(bucket) > conf.spillBudgetBytes

  /**
   * Groups one exchanged bucket. Over budget, spills it and returns the merged groups. The caller
   * groups buckets one at a time, so this store is closed before the next bucket starts.
   */
  private[scarlet] def finish(bucket: ColumnBatch, conf: ScarletConf): GroupedStringBatch =
    if (exceeds(bucket, conf)) then
      GroupByKey.refuseSpilledValue(ColumnHash.int32At(bucket, 1))
      core.spill(
        bucket,
        conf,
        GroupedStringBatch.empty,
        ColumnBatches.compactDictionaries,
        inputRowBytes,
        GroupByKey.groupStrings,
        append,
      )
    else GroupByKey.groupStrings(bucket)

  /** Spill files published since the last [[resetForTest]]. */
  private[scarlet] def filesWrittenForTest: Long = core.filesWrittenForTest

  /** Directory of the store most recently opened, or empty when none has been. */
  private[scarlet] def lastDirectoryForTest: String = core.lastDirectoryForTest

  /** Clears the file counter and the recorded directory. */
  private[scarlet] def resetForTest(): Unit = core.resetForTest()

  /**
   * Known keys append values. A new key is added at the end. Match is string equality, so two
   * dictionaries can merge. `""` matches `""`. `"é"` does not match `"e\u0301"`.
   */
  private def append(base: GroupedStringBatch, more: GroupedStringBatch): GroupedStringBatch =
    if (base.groups == 0) then more
    else if (more.groups == 0) then base
    else
      val order = LinkedHashMap.empty[String, ArrayBuffer[Int]]
      var group = 0
      while (group < base.groups) {
        order.put(
          base.keys.dictionary(base.keys.codes(group)),
          copyValues(base.values, base.offsets(group), base.offsets(group + 1)),
        )
        group += 1
      }
      group = 0
      while (group < more.groups) {
        val key = more.keys.dictionary(more.keys.codes(group))
        val values = order.getOrElseUpdate(key, ArrayBuffer.empty[Int])
        val from = more.offsets(group)
        val until = more.offsets(group + 1)
        var row = from
        while (row < until) {
          values += more.values(row)
          row += 1
        }
        group += 1
      }
      publishGroups(order)

  private def copyValues(values: Array[Int], from: Int, until: Int): ArrayBuffer[Int] =
    val copied = ArrayBuffer.empty[Int]
    var row = from
    while (row < until) {
      copied += values(row)
      row += 1
    }
    copied

  private def publishGroups(order: LinkedHashMap[String, ArrayBuffer[Int]]): GroupedStringBatch =
    val groups = order.size
    val dictionary = new Array[String](groups)
    val codes = new Array[Int](groups)
    val offsets = new Array[Int](groups + 1)
    val total = order.valuesIterator.map(_.length).sum
    val values = new Array[Int](total)
    var group = 0
    var cursor = 0
    order.foreach { (key, grouped) =>
      dictionary(group) = key
      codes(group) = group
      offsets(group) = cursor
      val groupedValues = grouped.iterator
      while (groupedValues.hasNext) {
        values(cursor) = groupedValues.next()
        cursor += 1
      }
      group += 1
    }
    offsets(groups) = cursor
    GroupedStringBatch(
      DictUtf8Column.of(dictionary, codes, Validity.allValid(groups), groups),
      offsets,
      values,
      Validity.allValid(values.length),
    )

  private def utf8Payload(dictionary: Array[String]): Long =
    dictionary.iterator
      .map(entry => entry.getBytes(StandardCharsets.UTF_8).length.toLong)
      .sum

  private def utf8At(batch: ColumnBatch): DictUtf8Column =
    ColumnKernel.asUtf8(ColumnKernel.columnAt(batch, 0), 0)
