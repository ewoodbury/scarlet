package com.ewoodbury.scarlet.columnar

import java.util.concurrent.atomic.{AtomicLong, AtomicReference}

import com.ewoodbury.scarlet.core.ScarletConf

/**
 * Shared post-exchange `groupByKey` spill shell. The caller supplies the estimate, the per-morsel
 * prepare, the group kernel, and the group merge, so the key type stays at the call site. A string
 * prepare compacts each morsel before the estimate, so the file is charged for the strings that
 * morsel uses. Each caller keeps its own core, so the file counters stay separate.
 */
private[columnar] final class GroupByKeySpillCore:

  private val filesWritten = new AtomicLong
  private val lastDirectory = new AtomicReference("")

  def filesWrittenForTest: Long = filesWritten.get

  def lastDirectoryForTest: String = lastDirectory.get

  def resetForTest(): Unit =
    filesWritten.set(0L)
    lastDirectory.set("")

  def spill[Group](
      bucket: ColumnBatch,
      conf: ScarletConf,
      empty: Group,
      prepare: ColumnBatch => ColumnBatch,
      estimate: ColumnBatch => Long,
      group: ColumnBatch => Group,
      append: (Group, Group) => Group,
  ): Group =
    val batchSize = conf.columnarBatchSize
    require(batchSize > 0, s"columnar batch size must be positive, got $batchSize")
    val morsels = ColumnBatches.slice(bucket, batchSize)
    val directory = SpillStore.directory(conf)
    lastDirectory.set(directory.toString)
    SpillStore.withSpill(directory, conf.spillMaxFiles, conf.spillMaxBytes) { store =>
      morsels.foldLeft(empty) { (accumulator, morsel) =>
        val prepared = prepare(morsel)
        val rows = prepared.length.toLong
        val bytes = estimate(prepared)
        if (bytes > conf.spillBudgetBytes) then
          throw new ClosedKernelRefusal(rows, bytes, conf.spillBudgetBytes)
        val file = publish(store, prepared)
        val grouped = group(readOne(file))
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
