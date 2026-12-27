package com.ewoodbury.scarlet.columnar.internal

import java.util.concurrent.atomic.{AtomicLong, AtomicReference}

import com.ewoodbury.scarlet.core.internal.EngineConfig

/**
 * The post-exchange spill shell shared by the bucket and hash-count spills. One call splits the
 * bucket, then publishes, reads back, reduces, and deletes one morsel at a time while folding a
 * running partial. The caller binds the estimate, split, per-morsel kernel, partial merge, and
 * empty-split result once per spill; the kernels stay at the call site and do not box keys.
 */
private[columnar] object SpillShell:

  /** Writes one morsel and counts the file. */
  def write(store: SpillStore, filesWritten: AtomicLong, morsel: ColumnBatch): SpillFile =
    val file = store.write(Vector(morsel))
    val _ = filesWritten.incrementAndGet()
    file

  /** The single batch a spill file must hold. */
  def single(file: SpillFile): ColumnBatch =
    file.read() match
      case Vector(morsel) => morsel
      case other =>
        throw new IllegalStateException(s"spill file holds ${other.length} batches")

private[columnar] class SpillShell:

  private[scarlet] val filesWritten = new AtomicLong
  private[scarlet] val lastDirectory = new AtomicReference("")

  def filesWrittenForTest: Long = filesWritten.get

  def lastDirectoryForTest: String = lastDirectory.get

  def resetForTest(): Unit =
    filesWritten.set(0L)
    lastDirectory.set("")

  def spill(
      bucket: ColumnBatch,
      parallelism: Int,
      batchSize: Int,
      conf: EngineConfig,
      estimated: Long,
      partitionAll: (ColumnBatch, Int, Int) => Vector[ColumnBatch],
      reduceOne: ColumnBatch => ColumnBatch,
      mergeTwo: (ColumnBatch, ColumnBatch) => ColumnBatch,
      onEmpty: () => ColumnBatch,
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
        val file = SpillShell.write(store, filesWritten, morsel)
        val partial = reduceOne(SpillShell.single(file))
        file.delete()
        Some(accumulator.fold(partial)(running => mergeTwo(running, partial)))
      }
      merged.getOrElse(onEmpty())
    }
