package com.ewoodbury.scarlet.columnar.internal

import java.util.concurrent.locks.{Lock, ReentrantReadWriteLock}

import com.ewoodbury.scarlet.core.MemoryLimitExceededException

/**
 * Rows that did not fit in memory, split on their keys into [[SpillParts.Width]] files. All rows
 * of one key go to one file. Several threads may [[add]] at once.
 *
 * `route` names the part of each row, or -1 for a row that nobody needs, and how many rows each
 * part gets.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] final class SpillParts(store: SpillStore, route: SpillParts.Route):

  /**
   * `level` counts how often these rows were split before. Each level reads other bits of the key
   * hash, so a part that is still too large splits again.
   */
  def this(store: SpillStore, keys: Vector[Int], level: Int) =
    this(store, SpillParts.byKeys(_, keys, level))

  private final class Part:
    private var writer = Option.empty[SpillWriter]

    def write(rows: ColumnBatch): Unit = synchronized {
      val open = writer.getOrElse {
        val opened = store.openPacked(rows.schema)
        writer = Some(opened)
        opened
      }
      open.write(rows)
    }

    def finish(): Option[SpillFile] = synchronized {
      val file = writer.flatMap(_.finish())
      writer = None
      file
    }

  private val parts = Vector.fill(SpillParts.Width)(new Part)

  // Threads split rows together. One that finds no room for it splits alone.
  private val splitting = new ReentrantReadWriteLock

  def add(batch: ColumnBatch): Unit = each(batch)(write)

  /** Gives `use` the rows of `batch` that belong to each part, and writes nothing. */
  def each(batch: ColumnBatch)(use: (Int, ColumnBatch) => Unit): Unit =
    // One slice at a time, so that writing rows out takes little memory on top of the rows.
    ColumnBatches.slice(batch, SpillParts.SliceRows).foreach(slice => splitUp(Vector(slice))(use))

  /** Splits a few small batches together, so that each part gets one larger batch of them. */
  def addAll(batches: Vector[ColumnBatch]): Unit = splitUp(batches)(write)

  /** Writes `rows` to the file of part `at`, to which they all have to belong. */
  def write(at: Int, rows: ColumnBatch): Unit = parts.lift(at).foreach(_.write(rows))

  private def splitUp(batches: Vector[ColumnBatch])(use: (Int, ColumnBatch) => Unit): Unit =
    val live = batches.filter(_.length > 0)
    if live.nonEmpty then
      split(live, splitting.readLock()) match
        case Right(rows) => handOut(rows, use)
        case Left(_) => live.foreach(alone(_, use))

  /**
   * Only the split is ever tried again, never what `use` does: that would write rows twice. So
   * this gives the failure back, and a failed write is not caught.
   */
  private def split(
      live: Vector[ColumnBatch],
      turn: Lock,
  ): Either[MemoryLimitExceededException, Vector[ColumnBatch]] =
    turn.lock()
    try
      val rows = DirectScatter.directPublish(live, SpillParts.Width, 1)(route)
      Right[MemoryLimitExceededException, Vector[ColumnBatch]](rows)
    catch
      case failure: MemoryLimitExceededException =>
        Left[MemoryLimitExceededException, Vector[ColumnBatch]](failure)
    finally turn.unlock()

  private def handOut(split: Vector[ColumnBatch], use: (Int, ColumnBatch) => Unit): Unit =
    split.zipWithIndex.foreach((rows, at) => if rows.length > 0 then use(at, rows))

  /** Splits `batch` while no other thread splits rows, in halves when even that takes too much. */
  private def alone(batch: ColumnBatch, use: (Int, ColumnBatch) => Unit): Unit =
    split(Vector(batch), splitting.writeLock()) match
      case Right(rows) => handOut(rows, use)
      case Left(failure) if batch.length <= SpillParts.LeastRows => throw failure
      case Left(_) => ColumnBatches.slice(batch, (batch.length + 1) / 2).foreach(alone(_, use))

  /** The files that hold rows. Nothing may be added after this. */
  def finish(): Vector[SpillFile] = finishAll().flatten

  /** The file of each part, None for a part without rows. Nothing may be added after this. */
  def finishAll(): Vector[Option[SpillFile]] = parts.map(_.finish())

private[scarlet] object SpillParts:

  type Route = ColumnBatch => (Array[Int], Array[Int])

  private val Bits = 5

  /** Files that one split writes. */
  val Width: Int = 1 << Bits

  /** Levels that each read bits of the hash that no other one reads. */
  val Levels: Int = 31 / Bits

  /** Rows that one split takes at most. */
  val SliceRows: Int = 65536

  /** Rows that are not split into smaller pieces to save memory. */
  private val LeastRows = 256

  private def byKeys(
      batch: ColumnBatch,
      keys: Vector[Int],
      level: Int,
  ): (Array[Int], Array[Int]) =
    val hashAt = KeyHash.of(batch, keys)
    routed(batch.length)(row => partOf(hashAt(row), level))

  /**
   * Splits rows on one join key. Rows of two sides whose keys are equal go to the same part. A row
   * without a key matches nothing: it is dropped unless `keepNulls`. So is a row whose part is not
   * in `wanted`, which holds the parts that the other side has rows for.
   */
  def byJoinKey(
      key: Int,
      level: Int,
      keepNulls: Boolean,
      wanted: Option[Vector[Boolean]],
  ): Route =
    val open = wanted.fold(Array.fill(Width)(true))(_.toArray)
    batch =>
      val hashAt = KeyHash.ofJoinKey(batch, key)
      val words = ColumnKernel.columnAt(batch, key).validity.words
      routed(batch.length) { row =>
        if !keepNulls && !Validity.isSet(words, row) then -1
        else
          val part = partOf(hashAt(row), level)
          if open(part) then part else -1
      }

  private def partOf(hash: Int, level: Int): Int = (hash >>> (level * Bits)) & (Width - 1)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private inline def routed(rows: Int)(inline partAt: Int => Int): (Array[Int], Array[Int]) =
    val to = new Array[Int](rows)
    val counts = new Array[Int](Width)
    var row = 0
    while row < rows do
      val part = partAt(row)
      to(row) = part
      if part >= 0 then counts(part) += 1
      row += 1
    (to, counts)
