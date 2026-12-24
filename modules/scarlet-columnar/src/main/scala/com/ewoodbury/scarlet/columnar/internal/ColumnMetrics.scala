package com.ewoodbury.scarlet.columnar.internal

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.{AtomicLong, AtomicReference}

import scala.annotation.unused

import com.ewoodbury.scarlet.core.internal.JobScope

/**
 * Receives one note per published batch, morsel visit, decoded row group, or primitive encode.
 *
 * [[ColumnMetrics]] holds one sink for the process. A note reads that reference once and calls it.
 * Morsel workers call [[visit]] and [[batch]] from several threads at once. [[decoded]] and
 * [[primitiveEncode]] run on those workers or on the task thread, and those calls overlap. An
 * implementation must be thread-safe. A plain field drops a note when two workers write it
 * together. [[CountingSink]] uses an atomic counter for each note for that reason.
 */
private[scarlet] trait MetricsSink:

  /** One published [[ColumnBatch]]. */
  def batch(): Unit

  /** One morsel handed to a worker. */
  def visit(): Unit

  /** `rows` decoded. A pair or triple row counts once, not once per cell. */
  def decoded(rows: Int): Unit

  /**
   * One owned, `ArraySeq`, or raw primitive copy. Ints, longs, doubles, booleans, and int pairs
   * count. A pair copies two arrays and counts once. The iterator fill does not call this.
   */
  def primitiveEncode(): Unit

  /**
   * One source range folded in place, with no encoded batch and no copy — the shape a filtered
   * count or sum takes when nothing downstream reads the columns. A run that only folds still
   * proves the columnar arm ran, which [[batch]] alone cannot show.
   */
  def fused(): Unit = ()

  /** One published spill file of `bytes`. */
  def spillPublished(bytes: Long): Unit = ()

/** Ignores every note. This is the sink installed at startup. */
private[scarlet] object NoOpSink extends MetricsSink:

  def batch(): Unit = ()

  def visit(): Unit = ()

  def decoded(@unused rows: Int): Unit = ()

  def primitiveEncode(): Unit = ()

/**
 * Counts notes for one installed window.
 *
 * Counters are atomic because [[MetricsSink]] notes arrive from several threads. A later
 * [[ColumnMetrics.install]] still replaces this sink for every thread.
 */
private[scarlet] final class CountingSink extends MetricsSink:

  private val batches = new AtomicLong(0L)
  private val visits = new AtomicLong(0L)
  private val decodedRows = new AtomicLong(0L)
  private val primitiveEncodes = new AtomicLong(0L)
  private val fusedFolds = new AtomicLong(0L)

  def batch(): Unit =
    val _ = batches.incrementAndGet()

  def visit(): Unit =
    val _ = visits.incrementAndGet()

  def decoded(rows: Int): Unit =
    val _ = decodedRows.addAndGet(rows.toLong)

  def primitiveEncode(): Unit =
    val _ = primitiveEncodes.incrementAndGet()

  override def fused(): Unit =
    val _ = fusedFolds.incrementAndGet()

  def batchCount: Long = batches.get()

  def visitCount: Long = visits.get()

  /** Rows decoded. A pair or triple row counts once, not once per cell. */
  def decodedValueCount: Long = decodedRows.get()

  /** Owned, `ArraySeq`, or raw primitive encodes, including booleans. A pair counts once. */
  def primitiveEncodeCount: Long = primitiveEncodes.get()

  /** Source ranges folded in place, with no encoded batch. */
  def fusedCount: Long = fusedFolds.get()

  private val spillFiles = new AtomicLong(0L)
  private val spillBytes = new AtomicLong(0L)

  override def spillPublished(bytes: Long): Unit =
    val _ = spillFiles.incrementAndGet()
    val _ = spillBytes.addAndGet(bytes)

  def spillFileCount: Long = spillFiles.get()

  def spillByteCount: Long = spillBytes.get()

/**
 * Counts published batches, morsel visits, decoded rows, and primitive source encodes on the
 * installed [[MetricsSink]]. [[NoOpSink]] starts installed, so nothing is recorded until a caller
 * installs a sink. [[withSink]] installs for one body and restores the previous sink afterwards,
 * when the body returns and when the body throws.
 *
 * The slot is one atomic reference. [[install]] is a single swap, so two overlapping installs
 * cannot observe the same previous sink. [[restore]] writes its argument and the last writer wins.
 * Only non-overlapping, properly nested use is supported. Overlapping restores can put back a sink
 * that another caller has already replaced. Tests run sequentially and restore [[NoOpSink]] in
 * `afterEach`.
 *
 * A primitive encode is one `ArraySeq.ofInt`, `ArraySeq.ofLong`, `ArraySeq.ofDouble`,
 * `ArraySeq.ofBoolean`, owned primitive array, or raw `intPairs(Array, Array)` copied into
 * columns. One note may copy two arrays: a pair encode copies the keys and the values and still
 * counts once. A boxed iterable does not count. A pair or triple row counts once when decoded.
 */
private[scarlet] object ColumnMetrics:

  private val current: AtomicReference[MetricsSink] = new AtomicReference(NoOpSink)

  private val jobs: ConcurrentHashMap[java.lang.Long, MetricsSink] = new ConcurrentHashMap()

  /**
   * The sink notes currently go to. A job-bound sink from [[withJobSink]] wins while that job is
   * on [[com.ewoodbury.scarlet.core.internal.JobScope]]. Otherwise this is the process-wide
   * installed sink. A later [[install]] is visible to readers that are not inside a job-bound
   * sink.
   */
  def sink: MetricsSink = active

  /**
   * Install `sink` and return the sink it replaced.
   *
   * One `getAndSet`. [[restore]] is last-writer-wins, and only non-overlapping, properly nested
   * use is supported.
   */
  def install(sink: MetricsSink): MetricsSink =
    current.getAndSet(sink)

  /** Put `previous` back. `previous` is the value [[install]] returned. The last restore wins. */
  def restore(previous: MetricsSink): Unit =
    current.set(previous)

  /**
   * Install `sink` for `body`, then restore the previous sink. The previous sink is restored when
   * `body` returns and when `body` throws. [[restore]] is last-writer-wins, so only
   * non-overlapping, properly nested use is supported.
   */
  def withSink[A](sink: MetricsSink)(body: => A): A =
    val previous = install(sink)
    try body
    finally restore(previous)

  /**
   * Bind `sink` to `jobId` for `body`. Notes taken while
   * [[com.ewoodbury.scarlet.core.internal.JobScope]] is that id, including on workers that inherit
   * the id, go to `sink` instead of the process-wide slot. Nested binds of the same id restore the
   * previous sink. Jobs do not share a map entry.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Null", "org.wartremover.warts.Equals"))
  def withJobSink[A](jobId: Long, sink: MetricsSink)(body: => A): A =
    val key = java.lang.Long.valueOf(jobId)
    val previous = jobs.put(key, sink)
    try body
    finally
      if previous == null then
        val _ = jobs.remove(key, sink)
      else
        val _ = jobs.put(key, previous)

  /** Batches on the installed [[CountingSink]], or zero when the sink is anything else. */
  def batchCount: Long = counting.fold(0L)(_.batchCount)

  /** Morsel visits on the installed [[CountingSink]], or zero when the sink is anything else. */
  def visitCount: Long = counting.fold(0L)(_.visitCount)

  /**
   * Rows decoded on the installed [[CountingSink]], or zero otherwise. A pair or triple row counts
   * once, not once per cell.
   */
  def decodedValueCount: Long = counting.fold(0L)(_.decodedValueCount)

  /**
   * Owned, `ArraySeq`, or raw primitive encodes on the installed [[CountingSink]], or zero
   * otherwise. Ints, longs, doubles, booleans, and int pairs count. A pair counts once.
   */
  def primitiveEncodeCount: Long = counting.fold(0L)(_.primitiveEncodeCount)

  /** Spill files published on the installed [[CountingSink]], or zero otherwise. */
  def spillFileCount: Long = counting.fold(0L)(_.spillFileCount)

  /** Spill bytes published on the installed [[CountingSink]], or zero otherwise. */
  def spillByteCount: Long = counting.fold(0L)(_.spillByteCount)

  private def counting: Option[CountingSink] = active match
    case sink: CountingSink => Some(sink)
    case _: MetricsSink => None

  /**
   * Prefer a job-bound sink when one is registered. When no job has bound a sink, skip the
   * JobScope and map lookup so the compatibility path stays one process-slot read.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Null", "org.wartremover.warts.Equals"))
  private def active: MetricsSink =
    if jobs.isEmpty then current.get()
    else
      JobScope.current match
        case Some(id) =>
          val bound = jobs.get(java.lang.Long.valueOf(id))
          if bound eq null then current.get() else bound
        case None => current.get()

  private[columnar] def batch(): Unit =
    active.batch()

  private[columnar] def visit(): Unit =
    active.visit()

  private[columnar] def decoded(rows: Int): Unit =
    active.decoded(rows)

  private[columnar] def primitiveEncode(): Unit =
    active.primitiveEncode()

  private[columnar] def fused(): Unit =
    active.fused()
