package com.ewoodbury.scarlet.parquet.internal

import java.io.RandomAccessFile
import java.nio.file.Path
import java.util.concurrent.atomic.AtomicReference

import scala.annotation.nowarn
import scala.util.control.NonFatal

import com.ewoodbury.scarlet.core.internal.{ColumnPart, ScarletFailure}
import com.ewoodbury.scarlet.core.{
  ColumnField,
  ScarletCancellationException,
  ScarletUnsupportedFailure,
  ScarletUserFailure,
}

/**
 * The files that one table reads, in the order of their rows.
 *
 * `byName` is for files that Scarlet found itself: each must have the columns of `fields`, in any
 * order. A file whose schema the caller wrote down must match it position by position.
 */
@SuppressWarnings(Array("org.wartremover.warts.SeqApply"))
private[parquet] final class ParquetFiles(
    val paths: Vector[Path],
    val fields: Vector[ColumnField],
    byName: Boolean,
    parts: Map[String, ColumnPart] = Map.empty,
    kept: ParquetFiles.Kept = new AtomicReference(None),
):

  /** The same files for a query that reads only `parts` of some columns. */
  def reading(parts: Map[String, ColumnPart]): ParquetFiles =
    new ParquetFiles(paths, fields, byName, parts, kept)

  /** Reads the parts that the query needs from `file`. */
  private[internal] def reader(
      index: Int,
      file: RandomAccessFile,
      found: ParquetMeta.FileMeta,
      onDecode: (Int, Int) => Unit,
  ): ParquetFileReader = new ParquetFileReader(paths(index), file, found, onDecode, parts)

  /** The footer of file `index`, with its columns in the order of [[fields]]. */
  def meta(index: Int, file: RandomAccessFile): ParquetMeta.FileMeta =
    val found = ParquetFiles.footer(paths(index), file)
    if byName then arranged(index, found)
    else
      ParquetReaderInternal.validate(found.leaves, fields)
      found

  def first: Path = paths(0)

  def open(index: Int): RandomAccessFile = new RandomAccessFile(paths(index).toFile, "r")

  /** The kept footer and its state, when the file is still in that state. */
  private def unchanged(): Option[(FileState, ParquetMeta.FileMeta)] =
    kept.get().filter((state, _) => FileState.of(first).contains(state))

  /**
   * What the footers say, without an open file. A file that did not change since the last query is
   * not opened.
   */
  def footers(): ParquetScan =
    unchanged() match
      case Some((_, found)) => new ParquetScan(this, Vector(found), None)
      case None =>
        val found = survey()
        found.close()
        found

  /**
   * The footer of the only file, which `file` has open. `before` is its state from before it was
   * opened, when that state was settled. The file must have the same state now, so `file` is not
   * another one that was replaced in between.
   */
  private def only(before: Option[FileState], file: RandomAccessFile): ParquetMeta.FileMeta =
    unchanged() match
      case Some((state, found)) if before.contains(state) => found
      case _ =>
        val found = meta(0, file)
        kept.set(before.filter(FileState.of(first).contains(_)).map(state => (state, found)))
        found

  /** Reads every footer. The caller closes the result. */
  def survey(): ParquetScan =
    if paths.sizeIs == 1 then
      val now = System.currentTimeMillis()
      val before = FileState.of(first).filter(_.settled(now))
      val file = open(0)
      try new ParquetScan(this, Vector(only(before, file)), Some(file))
      catch
        case NonFatal(error) =>
          file.close()
          throw error
    else
      val metas = ParquetFiles.each(paths.length) { index =>
        val file = open(index)
        try meta(index, file)
        finally file.close()
      }
      new ParquetScan(this, metas, None)

  /**
   * Chunks and leaves of a file in the order of the table, so everything after this may treat a
   * column's place in the table as its place in the file.
   */
  private def arranged(index: Int, found: ParquetMeta.FileMeta): ParquetMeta.FileMeta =
    val places = fields.map(field => found.leaves.indexWhere(_.name == field.name))
    if found.leaves.length != fields.length || places.contains(-1) then missing(index, found)
    fields.zip(places).foreach { (field, place) =>
      val kind = found.leaves(place).kind
      if kind != field.kind then
        refuse(
          index,
          s"column '${field.name}' is ${kind.label}, and it is ${field.kind.label} in ${paths(0)}",
        )
    }
    if places.corresponds(places.indices)(_ == _) then found
    else
      found.copy(
        leaves = places.map(found.leaves),
        rowGroups =
          found.rowGroups.map(group => group.copy(chunks = places.flatMap(group.chunks.lift(_)))),
        columnOrders = places.map(place => found.columnOrders.lift(place).contains(true)),
      )

  private def missing(index: Int, found: ParquetMeta.FileMeta): Nothing =
    val names = found.leaves.map(_.name)
    fields.find(field => !names.contains(field.name)) match
      case Some(field) =>
        refuse(index, s"column '${field.name}' of ${paths(0)} is missing")
      case None =>
        val extra = names.diff(fields.map(_.name)).mkString("'", "', '", "'")
        refuse(index, s"column $extra is not in ${paths(0)}")

  private def refuse(index: Int, reason: String): Nothing =
    throw ScarletFailure.user(
      s"${paths(index)} does not have the columns of the table: $reason",
    )

private[parquet] object ParquetFiles:

  /** The footer of a table of one file, with the state of the file that it was read from. */
  type Kept = AtomicReference[Option[(FileState, ParquetMeta.FileMeta)]]

  /** One file whose schema the caller wrote down. */
  def declared(path: Path, fields: Vector[ColumnField]): ParquetFiles =
    new ParquetFiles(Vector(path), fields, byName = false)

  /** The footer of `path`. An error in it names the file, because a table can have many. */
  def footer(path: Path, file: RandomAccessFile): ParquetMeta.FileMeta =
    try ParquetMeta.readFooter(file)
    catch
      case error: ScarletUserFailure =>
        throw ScarletFailure.user(s"$path: ${error.getMessage}", error)
      case error: ScarletUnsupportedFailure =>
        throw ScarletFailure.unsupported(s"$path: ${error.getMessage}", error)

  /** Below this many files the threads cost more than they save. */
  private val Few = 8

  private val Threads = 8

  /** `read` of 0 until `count`, on some threads when there are many. The first error is thrown. */
  private def each[A](count: Int)(read: Int => A): Vector[A] =
    if count < Few then Vector.tabulate(count)(read)
    else
      val step = (count + Threads - 1) / Threads
      @nowarn("id=E235") // The reader waits for this thread, so it must hear of any end.
      def part(from: Int): Either[Throwable, Vector[A]] =
        try
          Right[Throwable, Vector[A]](
            Vector.range(from, math.min(from + step, count)).map(read),
          )
        catch case error: Throwable => Left[Throwable, Vector[A]](error)
      val parts = Vector.range(0, count, step).map { from =>
        val done = new AtomicReference(Option.empty[Either[Throwable, Vector[A]]])
        val thread =
          new Thread(() => done.set(Some(part(from))), s"scarlet-parquet-footer-${from / step}")
        thread.setDaemon(true)
        thread.start()
        (thread, done)
      }
      try parts.foreach((thread, _) => thread.join())
      catch
        case _: InterruptedException =>
          Thread.currentThread().interrupt()
          throw new ScarletCancellationException("the thread of the query was interrupted")
      parts.flatMap { (_, done) =>
        done.get() match
          case Some(Right(found)) => found
          case Some(Left(error)) => throw error
          case None => throw new IllegalStateException("a footer was not read")
      }

/**
 * What the footers of [[ParquetFiles]] say, for one scan. The row groups of all files count as one
 * list, so workers share many small files as they share the groups of a large one.
 *
 * `held` is the open handle of a table of one file, so that a small scan opens it once.
 */
@SuppressWarnings(Array("org.wartremover.warts.SeqApply"))
private[parquet] final class ParquetScan(
    val files: ParquetFiles,
    metas: Vector[ParquetMeta.FileMeta],
    held: Option[RandomAccessFile],
) extends AutoCloseable:

  /** The first group of each file, and the number of all groups at the end. */
  private val starts: Array[Int] = metas.scanLeft(0)(_ + _.rowGroups.size).toArray

  private val spare = new AtomicReference(held)

  def groupCount: Int = starts(metas.length)

  /**
   * All row groups under the leaves of the first file. The files agree on names and kinds, and
   * [[stored]] says whether they also agree on how a column is written.
   */
  val meta: ParquetMeta.FileMeta =
    if metas.sizeIs == 1 then metas(0)
    else
      metas(0).copy(
        numRows = metas.iterator.map(_.numRows).sum,
        rowGroups = metas.flatMap(_.rowGroups),
        columnOrders = metas(0).columnOrders.indices.toVector
          .map(at => metas.forall(_.columnOrders.lift(at).contains(true))),
      )

  /** Whether the statistics of column `ordinal` have one meaning in all files. */
  def stored(ordinal: Int): Boolean =
    metas.sizeIs == 1 || {
      val first = metas(0).leaves.lift(ordinal).map(_.copy(optional = true))
      metas.forall(_.leaves.lift(ordinal).map(_.copy(optional = true)) == first)
    }

  /** The file of a group. */
  private def fileOf(group: Int): Int =
    val found = java.util.Arrays.binarySearch(starts, group)
    // Files without rows start where the next one starts, and the last of them has the group.
    if found < 0 then -found - 2
    else starts.lastIndexOf(group)

  /** Reads groups for one worker. It keeps the last file open. */
  def reader(onDecode: (Int, Int) => Unit): ParquetScan.Groups =
    new ParquetScan.Groups(this, onDecode)

  private[internal] def place(group: Int): (Int, Int) =
    val file = fileOf(group)
    (file, starts(file))

  private[internal] def openFile(
      index: Int,
      onDecode: (Int, Int) => Unit,
  ): ParquetFileReader =
    val (file, found) = spare.getAndSet(None) match
      case Some(open) => (open, metas(0))
      case None =>
        val open = files.open(index)
        try (open, files.meta(index, open))
        catch
          case NonFatal(error) =>
            open.close()
            throw error
    if found.rowGroups.size != starts(index + 1) - starts(index) then
      file.close()
      throw ScarletFailure.user(s"${files.paths(index)} changed while it was read")
    files.reader(index, file, found, onDecode)

  def close(): Unit = spare.getAndSet(None).foreach(_.close())

private[parquet] object ParquetScan:

  /** One worker's way to the row groups: at most one file is open. */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  final class Groups private[internal] (scan: ParquetScan, onDecode: (Int, Int) => Unit)
      extends AutoCloseable:

    private var open = Option.empty[(Int, ParquetFileReader)]
    private var start = 0

    /** The first group of the file that [[of]] opened last. */
    def first: Int = start

    /** The reader of the file that has `group`, which is group `group - first` there. */
    def of(group: Int): ParquetFileReader =
      val (file, from) = scan.place(group)
      open match
        case Some((`file`, reader)) => reader
        case _ =>
          close()
          val reader =
            scan.openFile(file, (inFile, column) => onDecode(from + inFile, column))
          open = Some((file, reader))
          start = from
          reader

    def close(): Unit =
      open.foreach((_, reader) => reader.close())
      open = None
