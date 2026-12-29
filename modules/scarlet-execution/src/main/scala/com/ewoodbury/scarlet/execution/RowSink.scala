package com.ewoodbury.scarlet.execution

import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicBoolean

import scala.collection.mutable.ArrayBuffer
import scala.jdk.CollectionConverters.*

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.ColumnField
import com.ewoodbury.scarlet.core.internal.{MemoryScope, Partition, Reservation}
import com.ewoodbury.scarlet.execution.WideColumnExchange.ColumnSlice

/** Takes the rows that a join gives. Each thread adds them to a [[RowSink.Worker]] of its own. */
private[execution] trait RowSink:

  /** The state of one more thread. `elsewhere` are arrays that somebody else keeps reserved. */
  def open(elsewhere: HeldBytes.Arrays): RowSink.Worker

private[execution] object RowSink:

  trait Worker extends AutoCloseable:

    /** Takes a batch and may keep its arrays. `at` is its place, where the order matters. */
    def add(batch: ColumnBatch, at: Int): Unit

    /** Hands over what is left. Nothing is added after this. */
    def finish(): Unit

    /** Gives back what the worker reserved, also when it did not finish. */
    def close(): Unit

/** Writes the columns `columns` of the rows into `parts`. */
private[execution] final class FileSink(
    parts: SpillParts,
    columns: Vector[Int],
    query: QueryContext,
) extends RowSink:

  def open(elsewhere: HeldBytes.Arrays): RowSink.Worker = new FileSink.Writer(
    parts,
    columns,
    elsewhere,
    query,
  )

@SuppressWarnings(
  Array("org.wartremover.warts.Var", "org.wartremover.warts.MutableDataStructures"),
)
private[execution] object FileSink:

  /** Holds rows until there are enough of them that each part gets a batch worth writing. */
  final class Writer(
      parts: SpillParts,
      columns: Vector[Int],
      elsewhere: HeldBytes.Arrays,
      query: QueryContext,
  ) extends RowSink.Worker:
    private val held = new ArrayBuffer[ColumnBatch]
    private val bytes = new HeldBytes(elsewhere)
    private val reserved = new SpillReservation(query.memory)
    private var rows = 0

    def add(batch: ColumnBatch, at: Int): Unit =
      val own = WideBatch.project(batch, columns)
      if own.length >= SpillParts.SliceRows then parts.add(own)
      else if own.length > 0 then
        held += own
        bytes.add(own)
        rows += own.length
        if rows >= SpillParts.SliceRows || !reserved.fitsOrLittle(bytes.total) then flush()

    private def flush(): Unit =
      parts.addAll(held.toVector)
      close()

    def finish(): Unit = flush()

    def close(): Unit =
      held.clear()
      bytes.clear()
      rows = 0
      reserved.close()

/**
 * Batches that stay in memory, each with its place. Small ones are joined, so that a reader does
 * not get thousands of them. One thread uses it.
 */
@SuppressWarnings(
  Array("org.wartremover.warts.Var", "org.wartremover.warts.MutableDataStructures"),
)
private[execution] final class HeldRows(elsewhere: HeldBytes.Arrays):
  private val done = new ArrayBuffer[(Int, ColumnBatch)]
  private val small = new ArrayBuffer[ColumnBatch]
  // Batches often share one dictionary, so those that are done are counted together.
  private val doneBytes = new HeldBytes(elsewhere)
  private val smallBytes = new HeldBytes(elsewhere)
  private var smallRows = 0
  private var doneRows = 0
  private var place = -1

  def rows: Int = doneRows + smallRows

  def bytes: Long = doneBytes.total + smallBytes.total

  def add(batch: ColumnBatch, at: Int): Unit =
    if batch.length > 0 then
      if at != place then join()
      place = at
      small += batch
      smallBytes.add(batch)
      smallRows += batch.length
      if smallRows >= HeldRows.FullRows then join()

  private def join(): Unit =
    if smallRows > 0 then
      val one =
        if small.sizeIs == 1 then small.toVector else Vector(ColumnBatches.concat(small.toVector))
      one.foreach { batch =>
        done += ((place, batch))
        doneBytes.add(batch)
      }
      doneRows += smallRows
      small.clear()
      smallBytes.clear()
      smallRows = 0

  /** All rows. They are no longer held here. */
  def take(): Vector[(Int, ColumnBatch)] =
    join()
    val all = done.toVector
    clear()
    all

  def clear(): Unit =
    done.clear()
    small.clear()
    doneBytes.clear()
    smallBytes.clear()
    smallRows = 0
    doneRows = 0

private[execution] object HeldRows:

  private val FullRows = 4096

  /** One partition for each place that has rows, in their order. */
  def partitions(
      fields: Vector[ColumnField],
      rows: Iterable[(Int, ColumnBatch)],
  ): Seq[Partition[ColumnSlice]] =
    val groups = rows.groupMap(_._1)(_._2).toVector.sortBy(_._1)
    if groups.isEmpty then ColumnSlices.one(fields, ColumnSlices.empty(fields))
    else groups.map((_, batches) => Partition(batches.map(ColumnSlice(fields, _)).toVector))

/** Keeps all rows in memory, for a result that nothing above can take in pieces. */
private[execution] final class CollectSink(fields: Vector[ColumnField]) extends RowSink:
  private val found = new ConcurrentLinkedQueue[(Int, ColumnBatch)]

  def open(elsewhere: HeldBytes.Arrays): RowSink.Worker = new RowSink.Worker:
    private val rows = new HeldRows(elsewhere)
    private val reserved = new Reservation(MemoryScope.current)

    def add(batch: ColumnBatch, at: Int): Unit =
      rows.add(batch, at)
      reserved.set(rows.bytes)

    def finish(): Unit = rows.take().foreach(found.add)

    def close(): Unit = reserved.close()

  def result: Seq[Partition[ColumnSlice]] = HeldRows.partitions(fields, found.asScala)

/** One side of a join, read to its end. */
private[execution] enum JoinSide:

  /** In memory, and reserved in `room`. */
  case Held(parts: Seq[Partition[ColumnSlice]], room: SpillReservation)

  /** The columns `columns` in one file for each part of the key hash that has rows. */
  case Filed(files: Vector[Option[SpillFile]], columns: Vector[Int])

/**
 * Keeps one side of a join in memory while it fits, and moves all of it to `files` once it does
 * not. `need` tells what so many bytes in so many rows take until the join has used them.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[execution] final class SideSink(
    fields: Vector[ColumnField],
    columns: Vector[Int],
    need: (Long, Int) => Long,
    files: () => SpillParts,
    query: QueryContext,
) extends RowSink:
  private lazy val parts: SpillParts = files()
  private val over = new AtomicBoolean(false)
  private val found = new ConcurrentLinkedQueue[(Int, ColumnBatch)]

  def open(elsewhere: HeldBytes.Arrays): RowSink.Worker = new RowSink.Worker:
    private val rows = new HeldRows(elsewhere)
    private val reserved = new SpillReservation(query.memory)
    private var writer = Option.empty[FileSink.Writer]

    def add(batch: ColumnBatch, at: Int): Unit =
      if over.get() then writing().add(batch, at)
      else
        rows.add(batch, at)
        if !reserved.fitsOrLittle(need(rows.bytes, rows.rows)) then
          over.set(true)
          val _ = writing()

    /** Once one worker has no room, all of them write what they hold. */
    private def writing(): FileSink.Writer = writer.getOrElse {
      val opened = new FileSink.Writer(parts, columns, elsewhere, query)
      writer = Some(opened)
      rows.take().foreach((at, batch) => opened.add(batch, at))
      reserved.close()
      opened
    }

    def finish(): Unit =
      if over.get() then writing().finish()
      else
        rows.take().foreach(found.add)
        // The whole side is reserved at once, in `result`.
        reserved.close()

    def close(): Unit =
      rows.clear()
      reserved.close()
      writer.foreach(_.close())

  /** Call this when every worker is done. */
  def result(): JoinSide =
    if over.get() then written()
    else
      val held = HeldRows.partitions(fields, found.asScala)
      found.clear()
      keep(held)

  /** `held` as a side, in files when it does not fit. */
  def keep(held: Seq[Partition[ColumnSlice]]): JoinSide =
    val rows = ExecutorBounded.batchesOf(held).map(_.length.toLong).sum
    val want = need(
      HeldBytes.of(ExecutorBounded.batchesOf(held)),
      math.min(rows, Int.MaxValue.toLong).toInt,
    )
    val room = new SpillReservation(query.memory)
    if rows == 0L || room.fitsOrLittle(want) then JoinSide.Held(held, room)
    else
      write(held)
      written()

  private def write(held: Seq[Partition[ColumnSlice]]): Unit =
    val _ = query.mapMorsels(
      ExecutorBounded.batchesOf(held).toVector,
      math.max(query.conf.threadPoolSize, 1),
    ) { (_, batch) => parts.add(WideBatch.project(batch, columns)) }

  private def written(): JoinSide =
    JoinSide.Filed(SpilledJoin.published(parts, query), columns)
