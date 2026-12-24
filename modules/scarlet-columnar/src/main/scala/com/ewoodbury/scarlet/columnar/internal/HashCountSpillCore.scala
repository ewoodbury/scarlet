package com.ewoodbury.scarlet.columnar.internal

import java.util.concurrent.atomic.{AtomicLong, AtomicReference}

import com.ewoodbury.scarlet.core.internal.EngineConfig

/**
 * Shared post-exchange countByKey spill shell. The caller supplies the byte estimate, the count
 * kernel, and the split, so the inner loops do not box keys. An int or long estimate reads the row
 * count. A string estimate also reads that bucket's dictionary.
 */
private[scarlet] final class HashCountSpillCore(
    estimate: ColumnBatch => Long,
    addCounts: ColumnBatch => ColumnBatch,
    partitionAll: (ColumnBatch, Int, Int) => Vector[ColumnBatch],
):

  private val filesWritten = new AtomicLong
  private val lastDirectory = new AtomicReference("")

  def exceeds(bucket: ColumnBatch, conf: EngineConfig): Boolean =
    conf.spillEnabled && estimate(bucket) > conf.spillBudgetBytes

  def finish(
      bucket: ColumnBatch,
      parallelism: Int,
      batchSize: Int,
      conf: EngineConfig,
  ): ColumnBatch =
    if (exceeds(bucket, conf)) then spill(bucket, parallelism, batchSize, conf)
    else addCounts(bucket)

  def filesWrittenForTest: Long = filesWritten.get

  def lastDirectoryForTest: String = lastDirectory.get

  def resetForTest(): Unit =
    filesWritten.set(0L)
    lastDirectory.set("")

  private def spill(
      bucket: ColumnBatch,
      parallelism: Int,
      batchSize: Int,
      conf: EngineConfig,
  ): ColumnBatch =
    val estimated = estimate(bucket)
    val parts = SpillStore.splitCount(bucket.length, estimated, conf)
    val directory = SpillStore.directory(conf)
    lastDirectory.set(directory.toString)
    SpillStore.withSpill(directory, conf.spillMaxFiles, conf.spillMaxBytes) { store =>
      val split = partitionAll(bucket, parts, parallelism)
      // One morsel at a time: publish, read back, count, delete. The store holds at most one
      // file, so `spillMaxFiles` is not a function of the row count. The sub-partitioned pieces
      // are materialised before this loop, and one piece's morsels are materialised as the fold
      // reaches that piece, so live memory is the input bucket, that copy, those morsels, one
      // read-back copy, the running partial, the fold table, and one open file.
      val morsels = split.iterator
        .filter(part => part.length > 0)
        .flatMap(part => ColumnBatches.slice(part, batchSize).iterator)
      val merged = morsels.foldLeft(Option.empty[ColumnBatch]) { (accumulator, morsel) =>
        val file = publish(store, morsel)
        val partial = countFile(file)
        file.delete()
        Some(accumulator.fold(partial)(running => fold(running, partial)))
      }
      merged.getOrElse {
        throw new IllegalStateException("spill produced no morsels for a non-empty bucket")
      }
    }

  private def publish(store: SpillStore, morsel: ColumnBatch): SpillFile =
    val file = store.write(Vector(morsel))
    val _ = filesWritten.incrementAndGet()
    file

  private def countFile(file: SpillFile): ColumnBatch =
    file.read() match
      case Vector(morsel) => addCounts(morsel)
      case other =>
        throw new IllegalStateException(s"spill file holds ${other.length} batches")

  private def fold(running: ColumnBatch, partial: ColumnBatch): ColumnBatch =
    addCounts(ColumnBatches.concat(Vector(running, partial)))
