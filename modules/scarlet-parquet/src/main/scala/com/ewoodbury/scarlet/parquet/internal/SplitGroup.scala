package com.ewoodbury.scarlet.parquet.internal

import scala.collection.mutable

import ParquetChunkDecode.ChunkSize

/**
 * One row group that several workers read at once. Its rows are cut into `pieces` of whole chunks,
 * and each worker takes the next piece until none is left. The workers share the dictionaries and
 * the pages, because a page may hold the rows of every piece.
 */
@SuppressWarnings(
  Array("org.wartremover.warts.Var", "org.wartremover.warts.MutableDataStructures"),
)
private[parquet] final class SplitGroup(val group: Int, rows: Int, val pieces: Int):
  import SplitGroup.*

  private val chunks = (rows.toLong + ChunkSize - 1L) / ChunkSize
  private var next = 0
  private var workers = 0
  private val finished = new Array[Boolean](pieces)
  private val dictionaries = mutable.HashMap.empty[Int, Dictionary]
  private val noted = mutable.HashSet.empty[Int]
  private val pages = mutable.HashMap.empty[Long, Shared]

  /** The first row of piece `piece`, or the number of rows for the one after the last. */
  def startOf(piece: Int): Int =
    math.min(chunks * piece / pieces * ChunkSize, rows.toLong).toInt

  def join(): Unit = synchronized(workers += 1)

  /** The pieces nobody has taken, for each worker there would be with one more. */
  def share: Double = synchronized((pieces - next).toDouble / (workers + 1))

  /** The next piece, or -1. */
  def take(): Int = synchronized {
    if next == pieces then -1
    else
      next += 1
      next - 1
  }

  /** The worker that took `piece` reads none of its rows again. */
  def finish(piece: Int): Unit = synchronized {
    finished(piece) = true
    val over = pages.filter((_, page) => unused(page)).toVector
    over.foreach(drop(_, _))
  }

  /** True once for each column. */
  def notes(leaf: Int): Boolean = synchronized(noted.add(leaf))

  /** The dictionary of a column, which the first worker that needs it reads. */
  def dictionary(leaf: Int)(read: => Option[Dictionary]): Option[Dictionary] =
    // Workers can still take pieces and pages while one reads a dictionary.
    dictionaries.synchronized {
      dictionaries.get(leaf).orElse {
        val found = read
        found.foreach(dictionaries.update(leaf, _))
        found
      }
    }

  /**
   * The page at `offset` of the file, which holds rows `from` until `until`. The first worker
   * opens it, and each calls [[leave]] once.
   */
  def page(offset: Long, from: Long, until: Long)(open: => OpenPage): OpenPage =
    val shared = synchronized {
      val found = pages.getOrElseUpdate(offset, new Shared(from, until))
      found.users += 1
      found
    }
    shared.get(open)

  def leave(offset: Long): Unit = synchronized {
    pages.get(offset).foreach { page =>
      page.users -= 1
      if unused(page) then drop(offset, page)
    }
  }

  /** A worker may not have come to a page yet that holds rows of its piece. */
  private def unused(page: Shared): Boolean =
    page.users == 0 && (0 until pieces).forall(piece =>
      finished(piece) || startOf(piece) >= page.until || startOf(piece + 1) <= page.from,
    )

  private def drop(offset: Long, page: Shared): Unit =
    val _ = pages.remove(offset)
    page.close()

@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object SplitGroup:

  /** One page, which other pages do not wait for while it is opened. */
  private final class Shared(val from: Long, val until: Long):
    var users = 0
    private var opened = Option.empty[OpenPage]

    def get(open: => OpenPage): OpenPage = synchronized {
      opened.getOrElse {
        val page = open
        opened = Some(page)
        page
      }
    }

    def close(): Unit = synchronized(opened.foreach(_.close()))

  /** A piece is at least this much, so that taking it costs nothing beside reading it. */
  private val PieceBytes = 1L << 20
  private val PieceChunks = 2L

  /** The most pieces of one group, and about how many the groups of one file have together. */
  private val MaxPieces = 32L
  private val FilePieces = 64.0

  /** Tests set this, to cut every row group into as many pieces as it has chunks. */
  @volatile private[scarlet] var finest = false

  /**
   * How many pieces each row group is read in. Only the file and the columns decide it, never the
   * number of workers, so that the batches of a query are the same with any number of them.
   */
  private[parquet] def piecesOf(meta: ParquetMeta.FileMeta, columns: Vector[Int]): Vector[Int] =
    val sizes = meta.rowGroups.map(group =>
      columns.flatMap(group.chunks.lift(_)).map(_.totalUncompressedSize).sum,
    )
    val total = math.max(sizes.sum, 1L).toDouble
    meta.rowGroups.zip(sizes).map { (group, bytes) =>
      val chunks = (group.numRows + ChunkSize - 1L) / ChunkSize
      // Every column must have a value or a null for every row, or a piece has no place to start.
      val even = group.numRows <= Int.MaxValue.toLong &&
        group.chunks.forall(_.numValues == group.numRows)
      val wanted =
        if !even then 1L
        else if finest then chunks
        else
          val part = math.ceil(FilePieces * bytes.toDouble / total).toLong
          Vector(part, bytes / PieceBytes, chunks / PieceChunks).foldLeft(MaxPieces)(math.min)
      math.max(wanted, 1L).toInt
    }
