package com.ewoodbury.scarlet.columnar

import java.util.concurrent.atomic.{AtomicLong, AtomicReference}

import scala.collection.mutable.{ArrayBuffer, LinkedHashMap}

import com.ewoodbury.scarlet.core.ScarletConf

/**
 * Spills one post-exchange int `groupByKey` bucket that does not fit in its budget.
 *
 * Estimate: the [[GroupTable]] [[GroupByKey]] allocates (4-byte key plus occupancy, slot, group,
 * and count). Zero rows allocate nothing. Spill off does not throw [[ClosedKernelRefusal]]:
 * `groupByKey` is outside the closed kernel. Shared spill, null-key, and refusal policy:
 * `docs/SPILL-AND-NULLS.md`.
 */

@SuppressWarnings(
  Array(
    "org.wartremover.warts.Var",
    "org.wartremover.warts.MutableDataStructures",
  ),
)
private[scarlet] object GroupByKeySpill:

  private val filesWritten = new AtomicLong
  private val lastDirectory = new AtomicReference("")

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

  /**
   * True when spill is on and this bucket's table estimate is strictly above the budget. An empty
   * bucket is false: the in-memory group allocates nothing.
   */
  private[scarlet] def exceeds(bucket: ColumnBatch, conf: ScarletConf): Boolean =
    conf.spillEnabled && inputRowBytes(bucket.length.toLong) > conf.spillBudgetBytes

  /**
   * Groups one exchanged bucket. Over budget, spills it and returns the merged groups. The caller
   * groups buckets one at a time, so this store is closed before the next bucket starts.
   */
  private[scarlet] def finish(bucket: ColumnBatch, conf: ScarletConf): GroupedIntBatch =
    if (exceeds(bucket, conf)) then
      GroupByKey.refuseSpilledValue(ColumnHash.int32At(bucket, 1))
      spill(bucket, conf)
    else GroupByKey.group(bucket)

  /** Spill files published since the last [[resetForTest]]. */
  private[scarlet] def filesWrittenForTest: Long = filesWritten.get

  /** Directory of the store most recently opened, or empty when none has been. */
  private[scarlet] def lastDirectoryForTest: String = lastDirectory.get

  /** Clears the file counter and the recorded directory. */
  private[scarlet] def resetForTest(): Unit =
    filesWritten.set(0L)
    lastDirectory.set("")

  private def spill(bucket: ColumnBatch, conf: ScarletConf): GroupedIntBatch =
    val batchSize = conf.columnarBatchSize
    require(batchSize > 0, s"columnar batch size must be positive, got $batchSize")
    val morsels = ColumnBatches.slice(bucket, batchSize)
    val directory = SpillStore.directory(conf)
    lastDirectory.set(directory.toString)
    SpillStore.withSpill(directory, conf.spillMaxFiles, conf.spillMaxBytes) { store =>
      morsels.foldLeft(GroupedIntBatch.empty) { (accumulator, morsel) =>
        val rows = morsel.length.toLong
        val bytes = inputRowBytes(rows)
        if (bytes > conf.spillBudgetBytes) then
          throw new ClosedKernelRefusal(rows, bytes, conf.spillBudgetBytes)
        val file = publish(store, morsel)
        val grouped = GroupByKey.group(readOne(file))
        file.delete()
        append(accumulator, grouped)
      }
    }

  private def publish(store: SpillStore, morsel: ColumnBatch): SpillFile =
    val file = store.write(Vector(morsel))
    val _ = filesWritten.incrementAndGet()
    file

  private def readOne(file: SpillFile): ColumnBatch =
    file.read() match
      case Vector(morsel) => morsel
      case other =>
        throw new IllegalStateException(s"spill file holds ${other.length} batches")

  /** Known keys append values. A new key is added at the end. First-seen order stays put. */
  private def append(base: GroupedIntBatch, more: GroupedIntBatch): GroupedIntBatch =
    if (base.groups == 0) then more
    else if (more.groups == 0) then base
    else
      val order = LinkedHashMap.empty[Int, ArrayBuffer[Int]]
      var group = 0
      while (group < base.groups) {
        order.put(
          base.keys.values(group),
          copyValues(base.values, base.offsets(group), base.offsets(group + 1)),
        )
        group += 1
      }
      group = 0
      while (group < more.groups) {
        val values = order.getOrElseUpdate(more.keys.values(group), ArrayBuffer.empty[Int])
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

  private def publishGroups(order: LinkedHashMap[Int, ArrayBuffer[Int]]): GroupedIntBatch =
    val groups = order.size
    val keys = new Array[Int](groups)
    val offsets = new Array[Int](groups + 1)
    val total = order.valuesIterator.map(_.length).sum
    val values = new Array[Int](total)
    var group = 0
    var cursor = 0
    order.foreach { (key, grouped) =>
      keys(group) = key
      offsets(group) = cursor
      val groupedValues = grouped.iterator
      while (groupedValues.hasNext) {
        values(cursor) = groupedValues.next()
        cursor += 1
      }
      group += 1
    }
    offsets(groups) = cursor
    GroupedIntBatch(
      Int32Column.of(keys, Validity.allValid(groups), groups),
      offsets,
      values,
      Validity.allValid(values.length),
    )
