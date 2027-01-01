package com.ewoodbury.scarlet.execution

import java.util.concurrent.atomic.AtomicInteger

import scala.collection.mutable.ArrayBuffer

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.Reservation
import com.ewoodbury.scarlet.core.{CancellationToken, ColumnField, ColumnKind}
import com.ewoodbury.scarlet.execution.Executor.Tree

/**
 * An inner or left join whose sides are files, split on the key. Each pair of files is joined on
 * its own: the right one is hashed and the left one read past it.
 *
 * A right file that does not fit is split once more, with its left file, on other bits of the
 * hash. That does not help when most of its rows have one key. Then as many right rows as fit are
 * hashed at a time, and the left file is read once for each such block.
 */
@SuppressWarnings(
  Array("org.wartremover.warts.Var", "org.wartremover.warts.MutableDataStructures"),
)
private[execution] final class PairJoin(
    join: Tree.Join,
    left: JoinSide.Filed,
    right: JoinSide.Filed,
    leftFields: Vector[ColumnField],
    rightFields: Vector[ColumnField],
    query: QueryContext,
):
  private val (leftOut, rightOut) =
    StreamedJoin.kept(join, leftFields.size, rightFields.size)

  /** What the join gives. */
  val fields: Vector[ColumnField] =
    leftOut.flatMap(leftFields.lift) ++ rightOut.flatMap(rightFields.lift)

  // The files hold only some columns of the sides, so their ordinals differ.
  private val leftKey = left.columns.indexOf(join.leftKey)
  private val rightKey = right.columns.indexOf(join.rightKey)
  private val leftHeld = left.columns.flatMap(leftFields.lift)
  private val rightHeld = right.columns.flatMap(rightFields.lift)
  private val others =
    join.sides.others.map((a, b) => (left.columns.indexOf(a), right.columns.indexOf(b)))
  private val leftPicks = leftOut.map(left.columns.indexOf(_))
  private val rightPicks = rightOut.map(right.columns.indexOf(_))
  private val need = PairJoin.need(rightFields.lift(join.rightKey).map(_.kind), others.nonEmpty)

  /** The pairs that can give rows. */
  val pairs: Vector[PairJoin.Pair] =
    left.files.zip(right.files).zipWithIndex.collect {
      case ((Some(rows), found), at) if found.isDefined || join.outer =>
        PairJoin.Pair(rows, found, at)
    }

  /**
   * How many pairs are joined at once, and what the right side of each may take. Pairs share half
   * of the room, so that they never wait for each other or for what takes the joined rows.
   */
  private lazy val (atOnce, room) =
    val memory = query.memory
    val whole = math.max(
      math.min(memory.budgetBytes, memory.free - memory.limit / 4L) / 2L,
      PairJoin.LeastRoom,
    )
    val sizes = pairs.flatMap(_.right).map(_.size * PairJoin.FileGrowth)
    // A few large files are split again, and should not hold up the others.
    val most = math.max(query.conf.threadPoolSize, 1)
    val together = Iterator
      .range(most, 1, -1)
      .find(count => sizes.count(_ <= whole / count) * 10L >= sizes.size * 9L)
      .getOrElse(1)
    (together, math.max(whole / together, PairJoin.LeastRoom))

  def together: Int = atOnce

  /** Gives `out` the joined rows of `pair`, and deletes its files. */
  def run(pair: PairJoin.Pair)(out: ColumnBatch => Unit): Unit =
    val _ = PairJoin.pairRuns.incrementAndGet()
    val smaller = new Smaller
    try joined(pair.left, pair.right, 0, canSplit = true, smaller, out)
    finally smaller.close()

  /** The files that a pair is split into. Opening a store reads its directory, so there is one. */
  private final class Smaller extends AutoCloseable:
    private var opened = Option.empty[SpillStore]

    def store: SpillStore = opened.getOrElse {
      val made = SpilledJoin.store(query)
      opened = Some(made)
      made
    }

    def close(): Unit = opened.foreach(_.close())

  private def joined(
      rows: SpillFile,
      found: Option[SpillFile],
      level: Int,
      canSplit: Boolean,
      smaller: Smaller,
      out: ColumnBatch => Unit,
  ): Unit =
    found match
      case None => probe(new Block, rows, None, out)
      case Some(file) =>
        val whole = canSplit && level + 1 < SpillParts.Levels
        val block = new Block
        val marks = new Marks
        try
          if !load(file, block, whole)(probe(block, rows, Some(marks), out)) then
            block.clear()
            split(rows, file, level + 1, smaller, out)
          else if marks.blocks == 0 then probe(block, rows, None, out)
          else
            if block.rows > 0 then probe(block, rows, Some(marks), out)
            if join.outer then unmatched(rows, marks, out)
        finally
          block.clear()
          marks.close()
        file.delete()
    rows.delete()

  /**
   * Reads `file` into `block`. When more does not fit it calls `full`, which empties the block, or
   * gives false at once if the file is to be split instead.
   */
  private def load(file: SpillFile, block: Block, whole: Boolean)(full: => Unit): Boolean =
    val batches = file.batches()
    try
      var fits = true
      while fits && batches.hasNext do
        CancellationToken.checkCurrent()
        val batch = batches.next()
        if !block.add(batch) then
          if whole then fits = false
          else
            if block.rows > 0 then
              val _ = PairJoin.blockRuns.incrementAndGet()
              full
            block.take(batch)
      fits
    finally batches.close()

  /** Splits both files of a pair on the next bits of the hash and joins the smaller pairs. */
  private def split(
      rows: SpillFile,
      found: SpillFile,
      level: Int,
      smaller: Smaller,
      out: ColumnBatch => Unit,
  ): Unit =
    def parted(file: SpillFile, columns: Int, route: SpillParts.Route) =
      val parts = new SpillParts(smaller.store, route)
      val writer = new FileSink.Writer(parts, Vector.range(0, columns), HeldBytes.none, query)
      try
        eachBatch(file)(writer.add(_, 0))
        writer.finish()
      finally writer.close()
      file.delete()
      SpilledJoin.published(parts, query)
    val _ = PairJoin.splitRuns.incrementAndGet()
    val before = found.size
    val rightFiles = parted(
      found,
      right.columns.size,
      SpillParts.byJoinKey(rightKey, level, keepNulls = false, None),
    )
    val wanted = Option.when(!join.outer)(rightFiles.map(_.isDefined))
    val leftFiles = parted(
      rows,
      left.columns.size,
      SpillParts.byJoinKey(leftKey, level, keepNulls = join.outer, wanted),
    )
    leftFiles.zip(rightFiles).foreach {
      case (Some(own), other) if other.isDefined || join.outer =>
        // A split that left nearly all rows together found one key, or a few.
        val again = other.forall(_.size * 10L < before * 9L)
        joined(own, other, level, again, smaller, out)
      case (_, other) => other.foreach(_.delete())
    }

  /** Reads the left file past the rows of `block`, and lets go of them. */
  private def probe(
      block: Block,
      rows: SpillFile,
      marks: Option[Marks],
      out: ColumnBatch => Unit,
  ): Unit =
    val held = new Reservation(Some(query.memory))
    try
      val table = JoinProbe.of(
        block.batches,
        leftHeld,
        rightHeld,
        leftKey,
        rightKey,
        others,
        leftPicks,
        rightPicks,
        held,
        join.outer && marks.isEmpty,
        exact = join.outer,
      )
      // The table has its own copy.
      block.clear()
      marks.foreach(_.start())
      eachPiece(rows) { piece =>
        val hits = marks.filter(_ => join.outer).map(_.next(piece.length))
        table.parts(piece).foreach { (first, rows) =>
          CancellationToken.checkCurrent()
          val whole = rows == piece.length
          val part = if whole then piece else ColumnBatches.copyRange(piece, first, rows)
          val hit = if whole then hits else hits.map(_ => new Array[Boolean](rows))
          val result = if marks.isEmpty then table.run(part) else table.matched(part, hit)
          for (all, own) <- hits.zip(hit) if !whole do mark(own, all, first)
          if result.length > 0 then out(result)
        }
      }
    finally held.close()

  /** Marks in `all` what `own`, the marks of the rows from `first` on, has. */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def mark(own: Array[Boolean], all: Array[Boolean], first: Int): Unit =
    var row = 0
    while row < own.length do
      if own(row) then all(first + row) = true
      row += 1

  /** The left rows that no block had a partner for. */
  private def unmatched(rows: SpillFile, marks: Marks, out: ColumnBatch => Unit): Unit =
    val held = new Reservation(Some(query.memory))
    try
      val none = JoinProbe.of(
        Vector.empty,
        leftHeld,
        rightHeld,
        leftKey,
        rightKey,
        Vector.empty,
        leftPicks,
        rightPicks,
        held,
      )
      marks.start()
      eachPiece(rows) { piece =>
        val result = none.unmatched(piece, marks.next(piece.length))
        if result.length > 0 then out(result)
      }
    finally held.close()

  /** Batches of a file, cut small enough that the rows they match stay few. */
  private def eachPiece(file: SpillFile)(body: ColumnBatch => Unit): Unit =
    eachBatch(file)(ColumnBatches.slice(_, PairJoin.PieceRows).foreach(body))

  private def eachBatch(file: SpillFile)(body: ColumnBatch => Unit): Unit =
    val reading = new Reservation(Some(query.memory))
    val batches = file.batches()
    try
      batches.foreach { batch =>
        CancellationToken.checkCurrent()
        reading.set(HeldBytes.of(Iterator.single(batch)))
        body(batch)
      }
    finally
      batches.close()
      reading.close()

  /** Right rows that are hashed together. */
  private final class Block:
    private val held = new ArrayBuffer[ColumnBatch]
    private val bytes = new HeldBytes
    private val reserved = new Reservation(Some(query.memory))
    private var count = 0

    def rows: Int = count

    def batches: Vector[ColumnBatch] = held.toVector

    /** False, with nothing added, when the hash table of all these rows would be too large. */
    def add(batch: ColumnBatch): Boolean =
      val own = HeldBytes.of(Iterator.single(batch))
      val want = need(bytes.total + own, count + batch.length)
      val fits = want <= room && (own <= query.memory.free || want <= PairJoin.LeastRoom)
      if fits then take(batch)
      fits

    def take(batch: ColumnBatch): Unit =
      held += batch
      bytes.add(batch)
      count += batch.length
      reserved.set(bytes.total)

    def clear(): Unit =
      held.clear()
      bytes.clear()
      count = 0
      reserved.close()

  /** Which left rows of a pair have matched a row of some block, for each piece in turn. */
  private final class Marks:
    private val pieces = new ArrayBuffer[Array[Boolean]]
    private val reserved = new Reservation(Some(query.memory))
    private var at = 0
    private var started = 0

    /** How many blocks were joined. */
    def blocks: Int = started

    def start(): Unit =
      started += 1
      at = 0

    def next(rows: Int): Array[Boolean] =
      val marks = pieces.lift(at).getOrElse {
        reserved.add(rows.toLong)
        val made = new Array[Boolean](rows)
        pieces += made
        made
      }
      at += 1
      marks

    def close(): Unit =
      pieces.clear()
      reserved.close()

private[execution] object PairJoin:

  private val pairRuns = new AtomicInteger(0)
  private val splitRuns = new AtomicInteger(0)
  private val blockRuns = new AtomicInteger(0)

  /** Pairs joined, pairs split again, and blocks joined before the last one of their pair. */
  def runsForTest: (Int, Int, Int) = (pairRuns.get(), splitRuns.get(), blockRuns.get())

  def resetRunsForTest(): Unit =
    pairRuns.set(0)
    splitRuns.set(0)
    blockRuns.set(0)

  /** Files of one part, and the place of the part. */
  final case class Pair(left: SpillFile, right: Option[SpillFile], at: Int)

  /** What hashing a file takes for each of its bytes, roughly. */
  private val FileGrowth = 6L

  /** What a pair may take in any case. Smaller files would only be more of them. */
  private val LeastRoom = 64L << 10

  /** Left rows that are joined at once. A scan gives its rows in batches of this size too. */
  private val PieceRows = 4096

  /** What it takes to hold so many bytes in so many right rows, copy them, and hash them. */
  def need(kind: Option[ColumnKind], paired: Boolean): (Long, Int) => Long =
    (bytes, rows) => 2L * bytes + kind.fold(0L)(JoinProbe.indexBytes(_, paired, rows))
