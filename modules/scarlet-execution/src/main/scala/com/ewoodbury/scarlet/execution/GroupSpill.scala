package com.ewoodbury.scarlet.execution

import scala.collection.mutable.ArrayBuffer

import com.ewoodbury.scarlet.columnar.internal.*

/**
 * Finishes a keyed group whose rows did not fit in memory. Workers [[add]] what they hold, which
 * [[SpillParts]] splits on the keys. Each part is then read back and merged on its own. A part
 * that still does not fit is written once more, split on other bits of the hash.
 *
 * The rows are partial groups, or rows as they were read when `folded` is given, which makes a
 * partial group of a batch of them. `merge` makes one batch of partial groups of several. `wanted`
 * gives the rows of a batch of finished groups that the query still needs.
 */
@SuppressWarnings(
  Array("org.wartremover.warts.Var", "org.wartremover.warts.MutableDataStructures"),
)
private[execution] final class GroupSpill(
    keys: Int,
    merge: Vector[ColumnBatch] => ColumnBatch,
    wanted: ColumnBatch => ColumnBatch,
    query: QueryContext,
) extends AutoCloseable:

  private final class Rows(val parts: SpillParts, val folded: Option[ColumnBatch => ColumnBatch])

  private var store = Option.empty[SpillStore]
  private var rows = Option.empty[Rows]

  /** Whether anything was written. */
  def used: Boolean = synchronized(rows.isDefined)

  /** Writes partial groups, whose first columns are the keys. */
  def add(partials: Iterable[ColumnBatch]): Unit =
    opened(Vector.range(0, keys), None).parts match
      case parts => partials.foreach(parts.add)

  /** Writes rows with the keys at `at`. One group writes all its rows with this, or none. */
  def addRaw(batches: Iterable[ColumnBatch], at: Vector[Int])(
      folded: ColumnBatch => ColumnBatch,
  ): Unit =
    opened(at, Some(folded)).parts match
      case parts => batches.foreach(parts.add)

  private def opened(at: Vector[Int], folded: Option[ColumnBatch => ColumnBatch]): Rows =
    synchronized {
      rows.getOrElse {
        val conf = query.conf
        val files = SpillStore.open(
          SpillStore.directory(conf),
          conf.spillMaxFiles,
          conf.spillMaxBytes,
        )
        store = Some(files)
        val made = new Rows(new SpillParts(files, at, 0), folded)
        rows = Some(made)
        made
      }
    }

  /** The groups of all rows, a batch or more of whole groups for each part. */
  def finish(): Vector[ColumnBatch] =
    synchronized(rows.zip(store)).fold(Vector.empty[ColumnBatch]) { (rows, store) =>
      val results = new Results
      try
        val files = publish(rows.parts)
        query
          .mapMorsels(files, together(files)) { (_, file) =>
            finishPart(store, file, rows.folded, 0, results)
          }
          .flatten
      finally results.close()
    }

  /** How many parts to read at once: as many as fit, so that they need not be split again. */
  private def together(files: Vector[SpillFile]): Int =
    val memory = query.memory
    val room = math.min(memory.free - memory.limit / 4L, memory.budgetBytes)
    val each = GroupSpill.FileGrowth * files.iterator.map(_.size).foldLeft(1L)(math.max)
    math.max(math.min(room / each, query.conf.threadPoolSize.toLong), 1L).toInt

  private def publish(parts: SpillParts): Vector[SpillFile] =
    SpillPublish.using("group") {
      val files = parts.finish()
      files.foreach(file => query.metrics.spillPublished(file.size))
      files
    }

  private def finishPart(
      store: SpillStore,
      file: SpillFile,
      folded: Option[ColumnBatch => ColumnBatch],
      level: Int,
      results: Results,
  ): Vector[ColumnBatch] =
    val part = new Part(store, level)
    try
      val batches = file.batches()
      try batches.foreach(batch => part.add(folded.fold(batch)(_(batch))))
      finally batches.close()
      file.delete()
      part.finish() match
        case Left(groups) =>
          val kept = wanted(groups)
          part.close()
          results.keep(kept)
          Vector(kept).filter(_.length > 0)
        case Right(files) =>
          files.flatMap(finishPart(store, _, None, level + 1, results))
    finally part.close()

  /** The groups of one part while it is read. */
  private final class Part(store: SpillStore, level: Int) extends AutoCloseable:
    private val held = new ArrayBuffer[ColumnBatch]
    private val bytes = new HeldBytes
    private val reserved = new SpillReservation(query.memory)
    private var rows = 0
    private var merged = 0
    private var split = Option.empty[SpillParts]

    def add(batch: ColumnBatch): Unit =
      hold(batch)
      if rows >= math.max(GroupSpill.MergeRows, 2 * merged) || !fits(bytes.total) then
        if fits(merging) then mergeHeld() else writeHeld()

    private def hold(batch: ColumnBatch): Unit =
      held += batch
      bytes.add(batch)
      rows += batch.length

    private def clear(): Unit =
      held.clear()
      bytes.clear()
      rows = 0
      merged = 0

    /** What the rows, the table that merges them and the groups it gives take together. */
    private def merging: Long =
      val columns = held.headOption.fold(0)(_.columns.size)
      if held.sizeIs <= 1 then bytes.total
      else 2L * bytes.total + GroupSpill.tableBytes(rows, columns)

    /** Call this once [[merging]] fits. */
    private def mergeHeld(): Unit =
      if held.sizeIs > 1 then
        val one = merge(held.toVector)
        clear()
        hold(one)
      merged = rows
      reserved.set(bytes.total)

    /**
     * Reserves `want`. False when it does not fit and the part can still be split. A small part is
     * not worth another file, so it fails only when a limit refuses it.
     */
    private def fits(want: Long): Boolean =
      reserved.fits(want) || {
        val whole = level + 1 >= SpillParts.Levels || want <= query.memory.leastSpill
        if whole then reserved.set(want)
        whole
      }

    private def writeHeld(): Unit =
      val parts = split.getOrElse {
        val opened = new SpillParts(store, Vector.range(0, keys), level + 1)
        split = Some(opened)
        opened
      }
      held.foreach(parts.add)
      clear()
      reserved.close()

    /** All groups of the part, or the files it was split into. */
    def finish(): Either[ColumnBatch, Vector[SpillFile]] =
      if split.isEmpty && !fits(merging) then writeHeld()
      split match
        case None =>
          mergeHeld()
          Left[ColumnBatch, Vector[SpillFile]](
            held.headOption.getOrElse(throw new IllegalStateException("a spilled part is empty")),
          )
        case Some(parts) =>
          if held.nonEmpty then writeHeld()
          Right[ColumnBatch, Vector[SpillFile]](publish(parts))

    def close(): Unit =
      clear()
      reserved.close()

  /** Keeps finished groups reserved until all parts are done. */
  private final class Results extends AutoCloseable:
    private val bytes = new HeldBytes
    private var reserved = 0L

    def keep(groups: ColumnBatch): Unit = synchronized {
      bytes.add(groups)
      val _ = query.memory.reserve(bytes.total - reserved)
      reserved = bytes.total
    }

    def close(): Unit = synchronized {
      val _ = query.memory.release(reserved)
      reserved = 0L
    }

  def close(): Unit = synchronized(store).foreach(_.close())

private[execution] object GroupSpill:

  /** Partial groups that one merge takes at least. */
  private val MergeRows = 65536

  /** What merging a part takes for each byte of its file, roughly. */
  private val FileGrowth = 6L

  /**
   * A hash table of `rows` groups. It is at most 70% full and its size is a power of two. A slot
   * takes a value and a mark for each key and measure.
   */
  private def tableBytes(rows: Int, columns: Int): Long =
    val slots = java.lang.Long.highestOneBit(math.max(rows * 10L / 7L, 16L)) * 2L
    slots * 9L * columns
