package com.ewoodbury.scarlet.columnar.internal

import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong, AtomicReference}

import com.ewoodbury.scarlet.core.internal.EngineConfig

/**
 * Shared post-exchange spill shell for one keyed bucket.
 *
 * The caller supplies the estimate, the split, the per-morsel kernel, the partial merge, and the
 * result when the split publishes nothing. An armed failure merges the running partial alone, then
 * throws, so the full fold never returns a batch. Each caller keeps its own core, so file counters
 * and armed failures stay separate. The kernels stay at the call site and do not box.
 */
private[columnar] object BucketSpillCore:

  /** Message of the exception thrown when a test asks the next spill merge to fail. */
  private[scarlet] val MergeFailed: String = "spill merge failed"

private[columnar] final class BucketSpillCore:

  private val filesWritten = new AtomicLong
  private val mergeFault = new AtomicBoolean(false)
  private val lastDirectory = new AtomicReference("")

  def filesWrittenForTest: Long = filesWritten.get

  def lastDirectoryForTest: String = lastDirectory.get

  def armMergeFailure(): Unit =
    mergeFault.set(true)

  def resetForTest(): Unit =
    filesWritten.set(0L)
    mergeFault.set(false)
    lastDirectory.set("")

  def spill(
      bucket: ColumnBatch,
      parallelism: Int,
      batchSize: Int,
      conf: EngineConfig,
      estimated: Long,
      partitionAll: (ColumnBatch, Int, Int) => Vector[ColumnBatch],
      reduceOne: ColumnBatch => ColumnBatch,
      merge: Vector[ColumnBatch] => ColumnBatch,
      empty: () => ColumnBatch,
  ): ColumnBatch =
    val parts = SpillStore.splitCount(bucket.length, estimated, conf)
    val directory = SpillStore.directory(conf)
    lastDirectory.set(directory.toString)
    SpillStore.withSpill(directory, conf.spillMaxFiles, conf.spillMaxBytes) { store =>
      val split = partitionAll(bucket, parts, parallelism)
      // One morsel at a time: publish, read back, reduce, delete. The store holds at most one
      // file, so `spillMaxFiles` is not a function of the row count. The sub-partitioned pieces
      // are materialised before this loop, and one piece's morsels are materialised as the fold
      // reaches that piece, so live memory is the input bucket, that copy, those morsels, one
      // read-back copy, the running partial, the fold table, and one open file.
      val morsels = split.iterator
        .filter(part => part.length > 0)
        .flatMap(part => ColumnBatches.slice(part, batchSize).iterator)
      val merged = morsels.foldLeft(Option.empty[ColumnBatch]) { (accumulator, morsel) =>
        val file = publish(store, morsel)
        val partial = readOne(file, reduceOne)
        file.delete()
        Some(accumulator.fold(partial)(running => fold(running, partial, merge)))
      }
      merged.getOrElse(empty())
    }

  private def publish(store: SpillStore, morsel: ColumnBatch): SpillFile =
    val file = store.write(Vector(morsel))
    val _ = filesWritten.incrementAndGet()
    file

  private def readOne(
      file: SpillFile,
      reduceOne: ColumnBatch => ColumnBatch,
  ): ColumnBatch =
    file.read() match
      case Vector(morsel) => reduceOne(morsel)
      case other =>
        throw new IllegalStateException(s"spill file holds ${other.length} batches")

  private def fold(
      running: ColumnBatch,
      partial: ColumnBatch,
      merge: Vector[ColumnBatch] => ColumnBatch,
  ): ColumnBatch =
    if (mergeFault.compareAndSet(true, false)) then
      val _ = merge(Vector(running))
      throw new IllegalStateException(BucketSpillCore.MergeFailed)
    else merge(Vector(running, partial))
