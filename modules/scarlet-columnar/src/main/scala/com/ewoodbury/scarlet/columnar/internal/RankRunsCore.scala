package com.ewoodbury.scarlet.columnar.internal

import java.util.Arrays
import java.util.concurrent.atomic.{AtomicInteger, AtomicLong, AtomicReference}

import scala.reflect.ClassTag

import com.ewoodbury.scarlet.core.internal.EngineConfig

/**
 * Shared shell of a rank split that spills when its input does not fit in the budget:
 * [[RankSplitRuns]] (int pairs), [[RankSplitLongRuns]] (long pairs), and [[StringRankSplitRuns]]
 * (string pairs). The kind supplies the per-batch estimate, the in-memory split, the run schema,
 * the k-way merge of one group, and the rank scatter. The merge loop, the cursor reads, and the
 * scatter loop stay in the kind's file and are not generic. This shell holds the gate, the run
 * writes, the fan-in passes, the counters, and the test hooks.
 *
 * Spill stays off unless [[com.ewoodbury.scarlet.core.internal.EngineConfig.spillEnabled]] is set.
 * An estimate at or under the budget calls the kind's in-memory split and writes nothing. The
 * estimate charges each non-empty input batch on its own, because the in-memory split keeps one
 * sorted batch per input batch, plus [[HeaderAllowance]] for that batch's array headers. It is the
 * only charge. It decides whether to spill and does not bound the working set below. The caller's
 * `batches` vector stays live.
 *
 * Over the budget, each input batch is one source partition. It is sorted whole by the kind's
 * in-memory split on that batch alone and written as one spill file. The sorted batch is then
 * released, so the next partition is not sorted while it is live. A partition is sorted whole, in
 * memory, before it is written, so one partition that does not fit still fails. A null key stays
 * null and orders as the kind's zero. A null value stays null. Empty batches are checked and not
 * written. A partition longer than `columnarBatchSize` is stored as several batches in that one
 * file, copied one slice at a time. [[sortAndSplitSelected]] is that split for a survivor index:
 * the estimate charges `count` rows per selection and does not charge a dropped row, and each live
 * prefix is sorted and written as one run. Dropped rows are not gathered and are not written.
 *
 * [[SpillStore.splitCount]] is not used. A rank split already has one run per input partition, and
 * the output boundaries have to stay the rank split's. Runs are reduced the way [[SortMergeRuns]]
 * reduces a side: a pass merges at most
 * [[com.ewoodbury.scarlet.core.internal.EngineConfig.spillFanIn]] runs into a new sorted file and
 * deletes that group's input runs once the output file is published. A group of one run is kept.
 * Passes repeat until one run remains, and that run is scattered by rank with [[RankBounds]]
 * boundaries. Ties break by input partition, then by row index inside that partition. A merge pass
 * holds at most `spillFanIn` open batches, one per run, plus `columnarBatchSize` accumulate
 * arrays. The rank scatter holds one input batch and every output partition.
 *
 * `partitions <= 0` and `parallelism <= 0` are rejected. `spillFanIn` below 2 is rejected when a
 * split spills, because a pass would not shrink the runs. One store is closed before the method
 * returns, on success and on throw, and that close deletes every run, including intermediate ones.
 *
 * @param WriteFailed
 *   thrown when a test asks the next run publish, initial or merged, to fail after the file is
 *   tracked.
 * @param MergeFailed
 *   thrown when a test asks one merge pass to fail after its temp file exists and before that run
 *   is published.
 * @param requireInput
 *   reject an empty `batches` vector instead of returning empty partitions.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] abstract class RankRunsCore[
    C <: RankRunsCore.Cursor: ClassTag,
    H,
    K,
    S,
](
    val WriteFailed: String,
    val MergeFailed: String,
    requireInput: Boolean,
):

  /** Per-batch allowance for array headers and alignment. One sorted input batch pays it once. */
  val HeaderAllowance: Long = 64L

  private val filesWritten = new AtomicLong
  private val mergePasses = new AtomicLong

  /** Publishes that succeed before the next one throws. Negative means the hook is off. */
  private val writesUntilFault = new AtomicInteger(-1)
  private val failAtPass = new AtomicInteger(0)
  private val lastDirectory = new AtomicReference("")

  /** Estimated bytes of `rows > 0` sorted rows of `batch`, without [[HeaderAllowance]]. */
  protected def rowBytes(batch: ColumnBatch, rows: Int): Long

  protected def inMemory(
      batches: Vector[ColumnBatch],
      partitions: Int,
      parallelism: Int,
  ): Vector[ColumnBatch]

  protected def inMemorySelected(
      selected: Vector[Selected],
      partitions: Int,
      parallelism: Int,
  ): Vector[ColumnBatch]

  protected def runSchema: Vector[LogicalType]

  protected def makeCursor(id: Int, file: SpillFile): C
  protected def makeHeap(length: Int): (H, Array[K])
  protected def effectiveKey(cursor: C): K
  protected def push(heap: H, id: Int): Unit
  protected def writeSorted(
      heap: H,
      keys: Array[K],
      cursors: Array[C],
      sink: SpillBatchWriter,
      batchSize: Int,
  ): Unit
  protected def scatterRun(rows: Int, partitions: Int, ready: () => Boolean)(
      write: S => Unit,
  ): Vector[ColumnBatch]
  protected def writeScatter(cursor: C, sink: S): Unit

  /** K-way merge of one group; the kind's [[writeSorted]] loop stays monomorphic. */
  private def mergeGroup(
      store: SpillStore,
      files: Vector[SpillFile],
      batchSize: Int,
      pass: Long,
  ): SpillFile =
    val cursors = RankRunsCore.openCursors(files)(makeCursor)
    try
      val (heap, keys) = makeHeap(cursors.length)
      var id = 0
      while (id < cursors.length) {
        if (cursors(id).ready) then
          keys(id) = effectiveKey(cursors(id))
          push(heap, id)
        id += 1
      }
      val merged = store.writeStreaming(runSchema) { sink =>
        failIfPass(pass)
        writeSorted(heap, keys, cursors, sink, batchSize)
      }
      recorded(merged)
    finally RankRunsCore.closeCursors(cursors)

  /** Scatters one sorted run into `partitions` outputs by rank. */
  private def scatter(file: SpillFile, rows: Int, partitions: Int): Vector[ColumnBatch] =
    val cursor = makeCursor(0, file)
    try scatterRun(rows, partitions, () => cursor.ready)(sink => writeScatter(cursor, sink))
    finally cursor.close()

  /** Estimated retained bytes of the sorted input. Zero when every batch is empty. */
  private[scarlet] def retainedBytes(batches: Vector[ColumnBatch]): Long =
    batches.iterator.map(batch => partitionBytes(batch, batch.length)).sum

  /** True when spill is on and the sorted-input estimate is strictly above the budget. */
  private[scarlet] def exceeds(batches: Vector[ColumnBatch], conf: EngineConfig): Boolean =
    conf.spillEnabled && retainedBytes(batches) > conf.spillBudgetBytes

  /**
   * Rank-splits `batches` into `partitions` outputs. Over the budget, spills and closes the store
   * before returning. Otherwise this is the in-memory split and it writes nothing.
   *
   * @param parallelism
   *   passed to the in-memory split. Unused on the spill path, which sorts one partition at a
   *   time. A non-positive value is rejected on both paths.
   */
  private[scarlet] def sortAndSplit(
      batches: Vector[ColumnBatch],
      partitions: Int,
      parallelism: Int,
      conf: EngineConfig,
  ): Vector[ColumnBatch] =
    require(partitions > 0, s"numPartitions must be positive, got $partitions")
    require(parallelism > 0, s"parallelism must be positive, got $parallelism")
    if (requireInput) then require(batches.nonEmpty, "sortAndSplit needs at least one batch")
    val rows = rowCount(batches.iterator.map(_.length), "sortAndSplit")
    if (rows == 0 || !exceeds(batches, conf)) then inMemory(batches, partitions, parallelism)
    else
      spill(rows, partitions, conf) { (store, batchSize) =>
        writeRuns(store, batches.iterator.map(sortPartition), batchSize)
      }

  /** [[sortAndSplit]] for a survivor index. */
  private[scarlet] def sortAndSplitSelected(
      selected: Vector[Selected],
      partitions: Int,
      parallelism: Int,
      conf: EngineConfig,
  ): Vector[ColumnBatch] =
    require(partitions > 0, s"numPartitions must be positive, got $partitions")
    require(parallelism > 0, s"parallelism must be positive, got $parallelism")
    require(selected.nonEmpty, "sortAndSplitSelected needs at least one batch")
    val rows = rowCount(selected.iterator.map(_.count), "sortAndSplitSelected")
    if (rows == 0 || !exceedsSelected(selected, conf)) then
      inMemorySelected(selected, partitions, parallelism)
    else
      spill(rows, partitions, conf) { (store, batchSize) =>
        writeRuns(store, selected.iterator.map(sortSelection), batchSize)
      }

  /**
   * True when [[sortAndSplitSelected]] would sort in memory. Spill off, an empty prefix, and an
   * estimate at or under the budget all fit.
   */
  private[scarlet] def fitsSelected(
      selected: Option[Vector[Selected]],
      conf: EngineConfig,
  ): Boolean =
    selected match
      case Some(parts) =>
        val rows = rowCount(parts.iterator.map(_.count), "sortAndSplitSelected")
        rows == 0 || !exceedsSelected(parts, conf)
      case None => true

  /** Spill files published since the last [[resetForTest]], including intermediate runs. */
  private[scarlet] def filesWrittenForTest: Long = filesWritten.get

  /** Completed merge passes since the last [[resetForTest]]. A single run completes none. */
  private[scarlet] def mergePassesForTest: Long = mergePasses.get

  /** Directory of the store most recently opened, or empty when none has been. */
  private[scarlet] def lastDirectoryForTest: String = lastDirectory.get

  /** The next run publish, initial or merged, records the file and then throws. */
  private[scarlet] def armWriteFailure(): Unit =
    writesUntilFault.set(0)

  /** `skip` publishes succeed. The next one records the file and then throws. */
  private[scarlet] def armWriteFailureAfter(skip: Int): Unit =
    require(skip >= 0, s"skip must be >= 0, got $skip")
    writesUntilFault.set(skip)

  /**
   * The 1-based merge pass throws inside its first new run, after the temp file exists and before
   * that run is published. Earlier passes have already published their runs.
   */
  private[scarlet] def armPassFailure(pass: Int): Unit =
    require(pass > 0, s"pass must be positive, got $pass")
    failAtPass.set(pass)

  /** Clears the file counter, the pass counter, the recorded directory, and armed failures. */
  private[scarlet] def resetForTest(): Unit =
    filesWritten.set(0L)
    mergePasses.set(0L)
    writesUntilFault.set(-1)
    failAtPass.set(0)
    lastDirectory.set("")

  /** Counts the file, then honors a write fault. Initial runs and merged runs both call this. */
  protected final def recorded(file: SpillFile): SpillFile =
    val _ = filesWritten.incrementAndGet()
    val remaining = writesUntilFault.getAndUpdate { current =>
      if (current <= 0) -1 else current - 1
    }
    if (remaining == 0) then throw new IllegalStateException(WriteFailed)
    file

  /** An armed pass failure runs after the temp file exists and before that run is published. */
  protected final def failIfPass(pass: Long): Unit =
    val armed = failAtPass.get
    if (armed > 0 && armed.toLong == pass) then
      failAtPass.set(0)
      throw new IllegalStateException(MergeFailed)

  private def partitionBytes(batch: ColumnBatch, rows: Int): Long =
    if (rows <= 0) then 0L else rowBytes(batch, rows) + HeaderAllowance

  /** Live-prefix charge. Same per-row price as [[retainedBytes]]. */
  private def exceedsSelected(selected: Vector[Selected], conf: EngineConfig): Boolean =
    conf.spillEnabled &&
      selected.iterator.map(one => partitionBytes(one.batch, one.count)).sum >
      conf.spillBudgetBytes

  private def rowCount(lengths: Iterator[Int], name: String): Int =
    val total = lengths.map(_.toLong).sum
    require(total <= Int.MaxValue.toLong, s"$name input reached $total rows")
    total.toInt

  private def spill(rows: Int, partitions: Int, conf: EngineConfig)(
      writeAll: (SpillStore, Int) => Vector[SpillFile],
  ): Vector[ColumnBatch] =
    // Cleared before open. A throw from the store constructor must not report a directory.
    lastDirectory.set("")
    val fanIn = conf.spillFanIn
    require(fanIn >= 2, s"spillFanIn must be >= 2, got $fanIn")
    val batchSize = conf.columnarBatchSize
    require(batchSize > 0, s"batch size must be positive, got $batchSize")
    val directory = SpillStore.directory(conf)
    SpillStore.withSpill(directory, conf.spillMaxFiles, conf.spillMaxBytes) { store =>
      lastDirectory.set(store.directory.toString)
      val runs = writeAll(store, batchSize)
      val merged = reduce(store, runs, fanIn, batchSize)
      scatter(merged, rows, partitions)
    }

  /**
   * Publishes each sorted partition as it is produced. An empty one is not a file. The iterator
   * sorts lazily, so the next partition is not sorted while this copy is live.
   */
  private def writeRuns(
      store: SpillStore,
      sorted: Iterator[ColumnBatch],
      batchSize: Int,
  ): Vector[SpillFile] =
    sorted.filter(_.length > 0).map(run => publishRun(store, run, batchSize)).toVector

  /**
   * Sorts the live prefix. The gathered batch has `count` rows, so a dropped row is not copied.
   */
  private def sortSelection(selected: Selected): ColumnBatch =
    only(
      inMemorySelected(Vector(selected), partitions = 1, parallelism = 1),
      selected.count,
      "the selection",
    )

  private def sortPartition(batch: ColumnBatch): ColumnBatch =
    only(inMemory(Vector(batch), partitions = 1, parallelism = 1), batch.length, "the input")

  private def only(sorted: Vector[ColumnBatch], rows: Int, source: String): ColumnBatch =
    sorted match
      case Vector(one) =>
        require(
          one.length == rows,
          s"sorted partition has ${one.length} rows and $source has $rows",
        )
        one
      case other =>
        throw new IllegalStateException(s"sorted partition produced ${other.length} batches")

  /** A batch no longer than `batchSize` is written as itself; a longer one one slice at a time. */
  private def publishRun(store: SpillStore, sorted: ColumnBatch, batchSize: Int): SpillFile =
    val file =
      if (sorted.length <= batchSize) then store.write(Vector(sorted))
      else
        store.writeStreaming(runSchema) { sink =>
          val pending = Morsels.of(sorted, batchSize).iterator
          while (pending.hasNext) {
            val morsel = pending.next()
            sink.write(ColumnBatches.copyRange(morsel.batch, morsel.start, morsel.length))
          }
        }
    recorded(file)

  /**
   * Merges `runs` until one file remains. Each completed pass counts for [[mergePassesForTest]].
   */
  private def reduce(
      store: SpillStore,
      runs: Vector[SpillFile],
      fanIn: Int,
      batchSize: Int,
  ): SpillFile =
    require(runs.nonEmpty, "rank split spilled rows and kept no run")
    var current = runs
    while (current.length > 1) {
      val pass = mergePasses.get + 1L
      val merged = mergePass(store, current, fanIn, batchSize, pass)
      require(
        merged.length < current.length,
        s"rank-split pass made no progress from ${current.length} runs",
      )
      current = merged
      val _ = mergePasses.incrementAndGet()
    }
    current match
      case Vector(file) => file
      case other =>
        throw new IllegalStateException(s"rank split reduced to ${other.length} runs")

  private def mergePass(
      store: SpillStore,
      runs: Vector[SpillFile],
      fanIn: Int,
      batchSize: Int,
      pass: Long,
  ): Vector[SpillFile] =
    runs.grouped(fanIn).toVector.map { group =>
      group match
        case Vector(file) => file
        case many =>
          val merged = mergeGroup(store, many, batchSize, pass)
          // The output is already published. These inputs are deleted after that, so the group's
          // inputs and the new run are both tracked until delete returns.
          many.foreach(_.delete())
          merged
    }

private[scarlet] object RankRunsCore:

  /**
   * One sorted run, read one batch at a time. [[close]] releases the channel if the caller stops
   * before the run is exhausted. The kind's [[install]] reads its key and value arrays.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  abstract class Cursor(val id: Int, file: SpillFile):
    private val source: Iterator[ColumnBatch] & AutoCloseable = file.batches()
    private var keyWords: Array[Long] = Array.emptyLongArray
    private var valueWords: Array[Long] = Array.emptyLongArray
    private var length: Int = 0
    protected var index: Int = 0

    /** Reads one batch's key and value arrays, then calls [[installed]]. */
    protected def install(batch: ColumnBatch): Unit

    /** Records the batch's validity words and row count and rewinds to its first row. */
    protected final def installed(keys: Array[Long], values: Array[Long], rows: Int): Unit =
      keyWords = keys
      valueWords = values
      length = rows
      index = 0

    final def close(): Unit = source.close()

    final def ready: Boolean =
      if (index < length) then true else refill()

    final def keyPresent: Boolean =
      live()
      Validity.isSet(keyWords, index)

    final def valuePresent: Boolean =
      live()
      Validity.isSet(valueWords, index)

    final def advance(): Unit =
      live()
      index += 1

    protected final def live(): Unit =
      require(index < length, "rank-split cursor is exhausted")

    private def refill(): Boolean =
      var found = false
      var continue = true
      while (continue) {
        if (!source.hasNext) then continue = false
        else
          install(source.next())
          if (index < length) then
            found = true
            continue = false
      }
      found

  /** Opens one cursor per file. A throw closes the cursors already open. */
  @scala.annotation.nowarn("id=E235") // Must close opened cursors even on OOM before rethrowing.
  def openCursors[C <: Cursor: ClassTag](files: Vector[SpillFile])(
      open: (Int, SpillFile) => C,
  ): Array[C] =
    val opened = files.iterator.zipWithIndex.foldLeft(Vector.empty[C]) { (acc, item) =>
      val (file, id) = item
      try acc :+ open(id, file)
      catch
        case thrown: Throwable =>
          acc.foreach(_.close())
          throw thrown
    }
    opened.toArray

  def closeCursors(cursors: Array[? <: Cursor]): Unit =
    cursors.foreach(_.close())

  /** Copies the filled prefix. The validity tail is masked, not copied one bit at a time. */
  def trimWords(words: Array[Long], rows: Int): Array[Long] =
    val count = (rows + 63) >>> 6
    val copied = Arrays.copyOf(words, count)
    val tail = rows & 63
    if (tail != 0) then copied(count - 1) = copied(count - 1) & Validity.tailMask(tail)
    copied

  def clearWords(words: Array[Long], filled: Int): Unit =
    val used = (filled + 63) >>> 6
    if (used > 0) then Arrays.fill(words, 0, used, 0L)
