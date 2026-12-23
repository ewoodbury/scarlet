package com.ewoodbury.scarlet.columnar.internal

import java.util.concurrent.atomic.{AtomicLong, AtomicReference}

import scala.collection.mutable.{ArrayBuffer, LinkedHashMap}

import com.ewoodbury.scarlet.core.internal.EngineConfig

/**
 * Shared post-exchange `groupByKey` spill. A kind supplies the estimate, the per-morsel prepare,
 * the group kernel, how a group batch is read, and how merged groups are published. The key type
 * therefore stays with the kind. A string prepare compacts each morsel before the estimate, so the
 * file is charged for the strings that morsel uses. Each kind is its own instance, so the file
 * counters stay separate.
 *
 * This is the spill path, which runs once per over-budget bucket and already boxes in its merge
 * map, so `K` and `V` are plain generics. The in-memory group kernels stay per kind.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Var",
    "org.wartremover.warts.MutableDataStructures",
  ),
)
private[scarlet] abstract class GroupByKeySpillCore[K, V, G]:

  /** Estimated bytes of the group table for this batch. Zero rows are zero. */
  protected def estimate(batch: ColumnBatch): Long

  /** Applied to each morsel before it is measured and written. */
  protected def prepare(morsel: ColumnBatch): ColumnBatch

  protected def group(batch: ColumnBatch): G

  protected def emptyGroups: G

  /** The value column, which must not hold a null on the spill path. */
  protected def valueColumn(bucket: ColumnBatch): Column

  protected def groupCount(grouped: G): Int

  protected def offsetsOf(grouped: G): Array[Int]

  protected def keyAt(grouped: G, group: Int): K

  protected def valueAt(grouped: G, row: Int): V

  /** Publish groups in map order. `offsets` has one more entry than the map. */
  protected def publish(order: LinkedHashMap[K, ArrayBuffer[V]], offsets: Array[Int]): G

  /**
   * True when spill is on and this bucket's table estimate is strictly above the budget. An empty
   * bucket is false: the in-memory group allocates nothing.
   */
  private[scarlet] final def exceeds(bucket: ColumnBatch, conf: EngineConfig): Boolean =
    conf.spillEnabled && estimate(bucket) > conf.spillBudgetBytes

  /**
   * Groups one exchanged bucket. Over budget, spills it and returns the merged groups. The caller
   * groups buckets one at a time, so this store is closed before the next bucket starts.
   */
  private[scarlet] final def finish(bucket: ColumnBatch, conf: EngineConfig): G =
    if (exceeds(bucket, conf)) then
      GroupByKey.refuseSpilledValue(valueColumn(bucket))
      spill(bucket, conf)
    else group(bucket)

  /** Spill files published since the last [[resetForTest]]. */
  private[scarlet] final def filesWrittenForTest: Long = filesWritten.get

  /** Directory of the store most recently opened, or empty when none has been. */
  private[scarlet] final def lastDirectoryForTest: String = lastDirectory.get

  /** Clears the file counter and the recorded directory. */
  private[scarlet] final def resetForTest(): Unit =
    filesWritten.set(0L)
    lastDirectory.set("")

  private val filesWritten = new AtomicLong
  private val lastDirectory = new AtomicReference("")

  private def spill(bucket: ColumnBatch, conf: EngineConfig): G =
    val batchSize = conf.columnarBatchSize
    require(batchSize > 0, s"columnar batch size must be positive, got $batchSize")
    val morsels = ColumnBatches.slice(bucket, batchSize)
    val directory = SpillStore.directory(conf)
    lastDirectory.set(directory.toString)
    SpillStore.withSpill(directory, conf.spillMaxFiles, conf.spillMaxBytes) { store =>
      morsels.foldLeft(emptyGroups) { (accumulator, morsel) =>
        val prepared = prepare(morsel)
        val rows = prepared.length.toLong
        val bytes = estimate(prepared)
        if (bytes > conf.spillBudgetBytes) then
          throw new ClosedKernelRefusal(rows, bytes, conf.spillBudgetBytes)
        val file = store.write(Vector(prepared))
        val _ = filesWritten.incrementAndGet()
        val grouped = group(readOne(file))
        file.delete()
        append(accumulator, grouped)
      }
    }

  private def readOne(file: SpillFile): ColumnBatch =
    file.read() match
      case Vector(morsel) => morsel
      case other =>
        throw new IllegalStateException(s"spill file holds ${other.length} batches")

  /** Known keys append values. A new key is added at the end. First-seen order stays put. */
  private def append(base: G, more: G): G =
    if (groupCount(base) == 0) then more
    else if (groupCount(more) == 0) then base
    else
      val order = LinkedHashMap.empty[K, ArrayBuffer[V]]
      addGroups(order, base)
      addGroups(order, more)
      val offsets = new Array[Int](order.size + 1)
      var group = 0
      var cursor = 0
      order.valuesIterator.foreach { values =>
        offsets(group) = cursor
        cursor += values.length
        group += 1
      }
      offsets(group) = cursor
      publish(order, offsets)

  /**
   * Hand each map key and each of its values, in map order, to the kind's writers: `key(group, k)`
   * and `value(index, v)` with `index` from `offsets(group)`. The writers are inline, so they
   * store straight into the kind's presized arrays.
   */
  protected inline def fill(order: LinkedHashMap[K, ArrayBuffer[V]], offsets: Array[Int])(
      inline key: (Int, K) => Unit,
      inline value: (Int, V) => Unit,
  ): Unit =
    val entries = order.iterator
    var group = 0
    while (entries.hasNext) {
      val (groupKey, grouped) = entries.next()
      key(group, groupKey)
      val groupValues = grouped.iterator
      var index = offsets(group)
      while (groupValues.hasNext) {
        value(index, groupValues.next())
        index += 1
      }
      group += 1
    }

  private def addGroups(order: LinkedHashMap[K, ArrayBuffer[V]], grouped: G): Unit =
    val offsets = offsetsOf(grouped)
    var group = 0
    while (group < groupCount(grouped)) {
      val values = order.getOrElseUpdate(keyAt(grouped, group), ArrayBuffer.empty[V])
      var row = offsets(group)
      while (row < offsets(group + 1)) {
        values += valueAt(grouped, row)
        row += 1
      }
      group += 1
    }
