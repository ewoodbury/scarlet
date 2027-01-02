package com.ewoodbury.scarlet.execution

import java.util.concurrent.{ConcurrentLinkedDeque, ConcurrentLinkedQueue}

import scala.collection.mutable.ArrayBuffer
import scala.jdk.CollectionConverters.*

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.{
  ChunkSpan,
  ColumnExpr,
  Partition,
  Reservation,
  WideInput,
}
import com.ewoodbury.scarlet.core.{CancellationToken, ColumnField}
import com.ewoodbury.scarlet.execution.Executor.{JoinSides, Piece, Step, Tree}
import com.ewoodbury.scarlet.execution.WideColumnExchange.ColumnSlice

/**
 * Joins of a query that may spill. Each side is read into memory while it fits. When all sides do,
 * the joins run as [[StreamedJoin]] and [[ColumnJoin]] run them. A side that does not fit goes to
 * files split on the join key, and so does the other side of its join, and [[PairJoin]] joins them
 * file by file. The joined rows go on to the next join, or into the group above, as they come.
 *
 * One instance runs one tree of joins, and owns all that has to be given back or deleted.
 */
private[execution] final class SpilledJoin private (query: QueryContext) extends AutoCloseable:

  import SpilledJoin.Flow

  private val owned = new ConcurrentLinkedDeque[AutoCloseable]
  private val workers = math.max(query.conf.threadPoolSize, 1)
  // What the filters take that the keys of one side made for the scan of another.
  private val filterBytes = new Reservation(Some(query.memory))
  owned.addFirst(() => filterBytes.close())

  def close(): Unit =
    QueryContext.firstFailure(
      Iterator
        .continually(Option(owned.pollFirst()))
        .takeWhile(_.isDefined)
        .flatten
        .map(one => () => one.close())
        .toVector*,
    ) match
      case Some(failure) => throw failure
      case None => ()

  private def owning[A <: AutoCloseable](one: A): A =
    owned.addFirst(one)
    one

  /** The rows of `tree`, of which nothing is read yet but the sides of its joins. */
  private def open(tree: Tree): Flow = tree match
    case Tree.Scan(scan) if SpilledJoin.streams(tree) =>
      scan.partitions match
        case parts: TableScanStream.ScanPartitions =>
          Flow.Scanned(scan, parts, ChunkPipe.of(parts.schema))
        case _ => Flow.Ready(Executor.eval(tree, query))
    case Tree.Chain(input, pieces)
        if SpilledJoin.narrow(pieces) &&
          (SpilledJoin.joins(input) || SpilledJoin.streams(input)) =>
      // `narrow` above guarantees every piece is `Piece.Narrow`.
      pieces.foldLeft(open(input))((flow, piece) => narrowed(flow, stepsOf(piece)))
    case join: Tree.Join => openJoin(join)
    case Tree.Union(left, right) => Flow.Many(open(left), () => open(right))
    case other => Flow.Ready(Executor.eval(other, query))

  /** The steps of a piece the `narrow` guard already admitted; anything else is a bug. */
  private def stepsOf(piece: Piece): Vector[Step] = piece match
    case Piece.Narrow(steps) => steps
    case other =>
      throw new IllegalStateException(s"narrow chain carries a non-Narrow piece: $other")

  private def narrowed(flow: Flow, steps: Vector[Step]): Flow = flow match
    case Flow.Scanned(scan, parts, pipe) => Flow.Scanned(scan, parts, pipe.narrow(steps))
    case Flow.Paired(pairs, pipe) => Flow.Paired(pairs, pipe.narrow(steps))
    case Flow.Held(parts, pipe) => Flow.Held(parts, pipe.narrow(steps))
    case Flow.Many(first, later) =>
      Flow.Many(narrowed(first, steps), () => narrowed(later(), steps))
    case Flow.Ready(parts) =>
      Flow.Ready(query.memory.holding(ExecutorBounded.batchesOf(parts)) {
        ExecutorBounded.narrowSlices(parts, steps, query)
      })

  private def openJoin(join: Tree.Join): Flow =
    JoinFilters.leftFirst(join, query) match
      case Some(target) =>
        val flow = open(join.left)
        val fields = flow.fields
        val columns = leftColumns(join, fields.size)
        val left =
          side(flow, columns, join.leftKey, join.outer, None)((bytes, _) => bytes)
        left match
          case JoinSide.Held(parts, room) =>
            // The group on the right needs the spill budget now.
            room.pin()
            JoinFilters.intoRight(target, parts, join.leftKey, filterBytes)
          case files: JoinSide.Filed =>
            withKeys(files, join.leftKey, fields)(
              JoinFilters.intoRight(target, _, 0, filterBytes),
            )
        val (right, rightFields) = rightSide(join, wantedBy(left))
        (left, right) match
          case (JoinSide.Held(rows, leftRoom), JoinSide.Held(found, rightRoom)) =>
            leftRoom.close()
            heldJoin(join, rows, found, rightRoom)
          case _ =>
            // A side that is still in memory is written now.
            val wanted = if join.outer then None else wantedBy(right)
            val leftFiles = filed(left, columns, join.leftKey, join.outer, wanted)
            val rightFiles = filed(
              right,
              rightColumns(join, rightFields.size),
              join.rightKey,
              keepNulls = false,
              wantedBy(left),
            )
            paired(join, leftFiles, rightFiles, fields, rightFields)
      case None =>
        val (right, rightFields) = rightSide(join, None)
        val filters = !join.outer && (!SpilledJoin.streams(join.left) ||
          JoinRuntimePushdown.probeScanInfo(join.left, join.leftKey).isDefined)
        right match
          case JoinSide.Held(found, room) =>
            val filter =
              if !filters then identity[Seq[Partition[ColumnSlice]]]
              else JoinFilters.intoLeft(join, found, join.rightKey, query, filterBytes)
            probed(join, open(join.left), found, room, filter)
          case files: JoinSide.Filed =>
            if filters then
              withKeys(files, join.rightKey, rightFields) { keys =>
                val _ = JoinFilters.intoLeft(join, keys, 0, query, filterBytes)
              }
            val flow = open(join.left)
            val wanted = if join.outer then None else wantedBy(right)
            val left =
              written(flow, leftColumns(join, flow.fields.size), join.leftKey, join.outer, wanted)
            paired(join, left, files, flow.fields, rightFields)

  /**
   * Reads back the join keys of a side in files, so that the scan of the other side can leave out
   * rows that match none of them. Does nothing when even the keys do not fit in memory.
   */
  @SuppressWarnings(Array("org.wartremover.warts.MutableDataStructures"))
  private def withKeys(side: JoinSide.Filed, key: Int, fields: Vector[ColumnField])(
      body: Seq[Partition[ColumnSlice]] => Unit,
  ): Unit =
    val at = side.columns.indexOf(key)
    val field = fields.lift(key).toVector
    val keys = new ArrayBuffer[ColumnSlice]
    val bytes = new HeldBytes
    val room = new SpillReservation(query.memory)
    try
      // A filter that lacks one key would lose rows, so it is made of all of them or not at all.
      val all = side.files.flatten.forall { file =>
        val batches = file.batches()
        try
          batches.forall { batch =>
            CancellationToken.checkCurrent()
            val own = WideBatch.project(batch, Vector(at))
            keys += ColumnSlice(field, own)
            bytes.add(own)
            room.fits(bytes.total)
          }
        finally batches.close()
      }
      if all && keys.nonEmpty then body(Seq(Partition(keys.toVector)))
    finally room.close()

  /** The join of `flow` with a right side that is in memory. */
  private def probed(
      join: Tree.Join,
      flow: Flow,
      found: Seq[Partition[ColumnSlice]],
      room: SpillReservation,
      filter: Seq[Partition[ColumnSlice]] => Seq[Partition[ColumnSlice]],
  ): Flow =
    flow match
      case Flow.Ready(parts) => heldJoin(join, filter(parts), found, room)
      case Flow.Many(_, _) if !query.conf.spillEnabled =>
        heldJoin(join, filter(collected(flow)), found, room)
      case _ =>
        val probe = hashed(join, flow.fields, found, room)
        probing(flow, probe)

  /** `flow` and then `probe` on each of its rows. */
  private def probing(flow: Flow, probe: StreamedJoin.Probe): Flow = flow match
    case Flow.Scanned(scan, parts, pipe) => Flow.Scanned(scan, parts, probe.after(pipe))
    case Flow.Paired(pairs, pipe) => Flow.Paired(pairs, probe.after(pipe))
    case Flow.Held(parts, pipe) => Flow.Held(parts, probe.after(pipe))
    case Flow.Ready(parts) =>
      Flow.Held(parts, probe.after(ChunkPipe.of(flow.fields)))
    case Flow.Many(first, later) =>
      Flow.Many(probing(first, probe), () => probing(later(), probe))

  /** The probe of `found`, which is hashed now, for left rows with the columns `left`. */
  private def hashed(
      join: Tree.Join,
      left: Vector[ColumnField],
      found: Seq[Partition[ColumnSlice]],
      room: SpillReservation,
  ): StreamedJoin.Probe =
    // From here on the table reserves what it takes, beside the rows it is made of.
    room.set(HeldBytes.of(ExecutorBounded.batchesOf(found)))
    val held = new Reservation(Some(query.memory))
    val _ = owning(new AutoCloseable { def close(): Unit = held.close() })
    val probe = StreamedJoin.probeOf(left, join, found, held)
    room.close()
    probe

  private def paired(
      join: Tree.Join,
      left: JoinSide.Filed,
      right: JoinSide.Filed,
      leftFields: Vector[ColumnField],
      rightFields: Vector[ColumnField],
  ): Flow =
    val pairs = new PairJoin(join, left, right, leftFields, rightFields, query)
    Flow.Paired(pairs, ChunkPipe.of(pairs.fields))

  /**
   * Both sides are in memory, and the right one is reserved in `room`. With spilling on, the right
   * one is hashed and the left rows go through it later, a range at a time on each worker. Without
   * it, all pairs are built as one result, which is what a tight limit is expected to refuse.
   */
  private def heldJoin(
      join: Tree.Join,
      left: Seq[Partition[ColumnSlice]],
      right: Seq[Partition[ColumnSlice]],
      room: SpillReservation,
  ): Flow =
    if query.conf.spillEnabled then
      val rows = Flow.Ready(left)
      // The left rows stay until they are read, while the right ones are hashed.
      val probe = query.memory.holding(ExecutorBounded.batchesOf(left)) {
        hashed(join, rows.fields, right, room)
      }
      probing(rows, probe)
    else
      room.close()
      Flow.Ready(Executor.joined(join, left, right, query))

  /** The columns of a left side of `width` columns that its join reads. */
  private def leftColumns(join: Tree.Join, width: Int): Vector[Int] =
    // Which columns come from the left does not depend on how many the right side has.
    val kept = join.keep.filter(_.nonEmpty).fold(Vector.range(0, width))(_.toVector)
    (join.leftKey +: (kept.filter(_ < width) ++ join.sides.others.map(_._1))).distinct.sorted

  private def rightColumns(join: Tree.Join, width: Int): Vector[Int] =
    join.sides.names.map(_._1.size) match
      case Some(left) =>
        val kept = StreamedJoin.kept(join, left, width)._2
        (join.rightKey +: (kept ++ join.sides.others.map(_._2))).distinct.sorted
      case None => Vector.range(0, width)

  /** The parts that a side in files has rows for. */
  private def wantedBy(side: JoinSide): Option[Vector[Boolean]] = side match
    case JoinSide.Filed(files, _) => Some(files.map(_.isDefined))
    case JoinSide.Held(_, _) => None

  private def rightSide(
      join: Tree.Join,
      wanted: Option[Vector[Boolean]],
  ): (JoinSide, Vector[ColumnField]) =
    val flow = open(join.right)
    val fields = flow.fields
    val need =
      PairJoin.need(fields.lift(join.rightKey).map(_.kind), join.sides.others.nonEmpty)
    (
      side(flow, rightColumns(join, fields.size), join.rightKey, keepNulls = false, wanted)(need),
      fields,
    )

  /** Reads `flow` to its end, into memory or into files split on column `key`. */
  private def side(
      flow: Flow,
      columns: Vector[Int],
      key: Int,
      keepNulls: Boolean,
      wanted: Option[Vector[Boolean]],
  )(need: (Long, Int) => Long): JoinSide =
    val sink = new SideSink(
      flow.fields,
      columns,
      need,
      () => parts(columns.indexOf(key), keepNulls, wanted),
      query,
    )
    val done = flow match
      case Flow.Ready(rows) => sink.keep(rows)
      case other =>
        into(other, sink)
        sink.result()
    done match
      case JoinSide.Held(_, room) =>
        val _ = owning(room)
      case _ => ()
    done

  /** `side` in files, which it may be already. */
  private def filed(
      side: JoinSide,
      columns: Vector[Int],
      key: Int,
      keepNulls: Boolean,
      wanted: Option[Vector[Boolean]],
  ): JoinSide.Filed = side match
    case files: JoinSide.Filed => files
    case JoinSide.Held(rows, room) =>
      room.close()
      written(Flow.Ready(rows), columns, key, keepNulls, wanted)

  /** Reads `flow` to its end, into files split on column `key`. */
  private def written(
      flow: Flow,
      columns: Vector[Int],
      key: Int,
      keepNulls: Boolean,
      wanted: Option[Vector[Boolean]],
  ): JoinSide.Filed =
    val files = parts(columns.indexOf(key), keepNulls, wanted)
    into(flow, new FileSink(files, columns, query))
    JoinSide.Filed(SpilledJoin.published(files, query), columns)

  /** Files for rows whose join key is column `key`. */
  private def parts(key: Int, keepNulls: Boolean, wanted: Option[Vector[Boolean]]): SpillParts =
    new SpillParts(
      owning(SpilledJoin.store(query)),
      SpillParts.byJoinKey(key, 0, keepNulls, wanted),
    )

  /** Runs `flow` and gives its rows to `sink`. */
  private def into(flow: Flow, sink: RowSink): Unit = flow match
    case Flow.Scanned(_, parts, pipe) => scanned(parts, pipe, sink)
    case Flow.Paired(pairs, pipe) =>
      spread(pairs.pairs, pairs.together, pipe, sink)((pair, out) => pairs.run(pair)(out))
    case Flow.Held(rows, pipe) => heldInto(rows, pipe, sink)
    case Flow.Ready(rows) => heldInto(rows, ChunkPipe.of(flow.fields), sink)
    case Flow.Many(first, later) =>
      into(first, sink)
      into(later(), sink)

  /** Sends `rows`, a range at a time on each worker, through `pipe` to `sink`. */
  private def heldInto(
      rows: Seq[Partition[ColumnSlice]],
      pipe: ChunkPipe,
      sink: RowSink,
  ): Unit =
    val batches = ExecutorBounded.batchesOf(rows).toVector
    val ranges = batches.flatMap { batch =>
      ColumnBatches.cuts(batch.length, SpilledJoin.RangeRows).map((batch, _, _))
    }
    query.memory.holding(batches.iterator) {
      spread(ranges, workers, pipe, sink) { case ((batch, from, length), out) =>
        out(
          if length == batch.length then batch else ColumnBatches.copyRange(batch, from, length),
        )
      }
    }

  private final class Worker(pipe: ChunkPipe, sink: RowSink):
    val runner: ChunkPipe.Runner = pipe.open()
    val rows: RowSink.Worker = sink.open(pipe.held)

    /** True when no array of `batch` is read again. */
    def add(batch: ColumnBatch, at: Int): Boolean =
      @SuppressWarnings(Array("org.wartremover.warts.Var"))
      var free = addRows(runner.run(batch), at)
      while runner.more do free = addRows(runner.next(), at) && free
      free

    private def addRows(out: ColumnBatch, at: Int): Boolean =
      if out.length == 0 then
        runner.reuse()
        true
      else
        val free = runner.keep()
        rows.add(out, at)
        free

  private def scanned(
      parts: TableScanStream.ScanPartitions,
      pipe: ChunkPipe,
      sink: RowSink,
  ): Unit =
    val align = new ScanAlign(pipe.from, parts)
    val opened = new ConcurrentLinkedQueue[Worker]
    try
      val _ = parts
        .foldChunks(
          align.names,
          workers,
          () =>
            val worker = new Worker(pipe, sink)
            val _ = opened.add(worker)
            (worker, align.open())
          ,
          (state: (Worker, ScanAlign.Worker), inputs: Vector[WideInput], span: ChunkSpan) =>
            state._1.add(state._2(inputs, span.rows), span.group),
        )
        .getOrElse(throw new IllegalStateException("a scan that could be streamed no longer can"))
      finish(opened)
    finally opened.forEach(_.rows.close())

  /** Runs `body` for each item, `together` at once, and sends what it gives through `pipe`. */
  private def spread[A](items: Vector[A], together: Int, pipe: ChunkPipe, sink: RowSink)(
      body: (A, ColumnBatch => Unit) => Unit,
  ): Unit =
    val opened = new ConcurrentLinkedQueue[Worker]
    val idle = new ConcurrentLinkedQueue[Worker]
    try
      val _ = query.mapMorsels(items, together) { (at, item) =>
        val worker = Option(idle.poll()).getOrElse {
          val made = new Worker(pipe, sink)
          val _ = opened.add(made)
          made
        }
        body(item, batch => { val _ = worker.add(batch, at) })
        val _ = idle.add(worker)
      }
      finish(opened)
    finally opened.forEach(_.rows.close())

  private def finish(opened: ConcurrentLinkedQueue[Worker]): Unit =
    val _ = query.mapMorsels(opened.asScala.toVector, workers)((_, worker) => worker.rows.finish())

  private def collected(flow: Flow): Seq[Partition[ColumnSlice]] = flow match
    case Flow.Ready(parts) => parts
    case Flow.Scanned(_, parts, pipe) => StreamedJoin.collected(parts, pipe, query)
    case Flow.Paired(_, _) | Flow.Held(_, _) =>
      val sink = new CollectSink(flow.fields)
      into(flow, sink)
      sink.result
    case Flow.Many(first, later) =>
      val rows = collected(first)
      query.memory.holding(ExecutorBounded.batchesOf(rows)) {
        rows ++ collected(later())
      }

  private def folded(tree: Tree, pieces: Vector[Piece]): (Int, Seq[Partition[ColumnSlice]]) =
    open(tree) match
      case Flow.Ready(parts) => (0, parts)
      case Flow.Scanned(scan, parts, pipe) =>
        StreamedJoin.finished(scan, parts, pipe, pieces, query)
      case other => foldJoined(other, pieces)

  /** Runs the leading narrow steps of `pieces`, then a group, one batch at a time. */
  private def foldJoined(flow: Flow, pieces: Vector[Piece]): (Int, Seq[Partition[ColumnSlice]]) =
    val (steps, rest) = StreamedJoin.split(pieces)
    val narrow = pieces.size - rest.size
    val narrowedFlow = narrowed(flow, steps)
    val having = Executor.leadingFilters(rest.drop(1))
    rest.headOption.flatMap(SpilledGroup.of(narrowedFlow.fields, _, having, query)) match
      case Some(group) =>
        val _ = owning(group)
        into(narrowedFlow, group)
        (narrow + 1, group.result())
      case None => (narrow, collected(narrowedFlow))

  /** The number of rows `tree` gives. Each batch is counted and then dropped. */
  private def countTree(tree: Tree): Long = countFlow(open(tree))

  private def countFlow(flow: Flow): Long = flow match
    case Flow.Ready(parts) =>
      ExecutorBounded.batchesOf(parts).iterator.map(_.length.toLong).sum
    case other =>
      val sink = new CountSink
      into(other, sink)
      sink.total

  /** Adds row counts and keeps none of the batches. */
  private final class CountSink extends RowSink:
    private val totalRows = new java.util.concurrent.atomic.AtomicLong

    def total: Long = totalRows.get()

    def open(elsewhere: HeldBytes.Arrays): RowSink.Worker = new RowSink.Worker:
      private val rows = new java.util.concurrent.atomic.AtomicLong

      def add(batch: ColumnBatch, at: Int): Unit =
        val _ = at
        val _ = rows.addAndGet(batch.length.toLong)

      def finish(): Unit =
        val _ = totalRows.addAndGet(rows.get())

      def close(): Unit = ()

private[execution] object SpilledJoin:

  /** The rows in memory that a worker takes at once. */
  private val RangeRows = 1 << 16

  /** Rows that a join, or what comes before it, still has to give. */
  private enum Flow:
    /** What `pipe` makes of a scan. */
    case Scanned(
        scan: PhysicalOp.Scan,
        parts: TableScanStream.ScanPartitions,
        pipe: ChunkPipe,
    )

    /** What `pipe` makes of a join of files. */
    case Paired(pairs: PairJoin, pipe: ChunkPipe)

    /** Rows in memory. */
    case Ready(parts: Seq[Partition[ColumnSlice]])

    /** What `pipe` makes of rows in memory. */
    case Held(parts: Seq[Partition[ColumnSlice]], pipe: ChunkPipe)

    /** The rows of `first`, and then those of `later`, which nothing has read yet. */
    case Many(first: Flow, later: () => Flow)

    def fields: Vector[ColumnField] = this match
      case Scanned(_, _, pipe) => pipe.fields
      case Paired(_, pipe) => pipe.fields
      case Held(_, pipe) => pipe.fields
      case Many(first, _) => first.fields
      case Ready(parts) => ColumnSlices.fields(parts, "wide join side has no schema")

  /**
   * How many rows `tree` gives when spilling is on, counting each batch as it arrives. None when
   * `tree` is not a join tree, or spilling is off and the ordinary count should run.
   */
  def countRows(tree: Tree, query: QueryContext): Option[Long] =
    if !query.conf.spillEnabled || !joins(tree) then None
    else
      // Annotate starts from "keep every column", and the count itself reads none, so a filter's
      // columns never reach the join. Project them here. JoinLiveness is owned by another change.
      val counted = countInputs(tree).getOrElse(tree)
      Some(within(query)(_.countTree(JoinLiveness.annotate(counted))))

  /**
   * Each join input kept down to its key and the columns the count's filters read. [[None]] when
   * that rewrite is not exact, so the count stays on the tree it was given.
   */
  private def countInputs(tree: Tree): Option[Tree] = tree match
    case Tree.Chain(join: Tree.Join, pieces) => projectCount(join, pieces)
    case join: Tree.Join => projectCount(join, Vector.empty)
    case _ => None

  private def projectCount(join: Tree.Join, pieces: Vector[Piece]): Option[Tree] =
    if join.outer || join.keep.isDefined then None
    else
      join.sides.names.flatMap { (leftNames, rightNames) =>
        val leftW = leftNames.size
        val rightW = rightNames.size
        val width = leftW + rightW - 1
        readsOf(pieces, width).flatMap { wanted =>
          if wanted.exists(ordinal => ordinal < 0 || ordinal >= width) then None
          else
            val leftNeed =
              Set(join.leftKey) ++ join.sides.others.map(_._1) ++ wanted.filter(_ < leftW)
            val rightFrom = wanted.filter(_ >= leftW).flatMap { ordinal =>
              rightInput(ordinal - leftW, join.rightKey, rightW)
            }
            val rightNeed = Set(join.rightKey) ++ join.sides.others.map(_._2) ++ rightFrom
            for
              leftKept <- keptOrdinals(leftNames, leftNeed)
              rightKept <- keptOrdinals(rightNames, rightNeed)
              if leftKept.size < leftW || rightKept.size < rightW
              leftTree <- projected(join.left, leftNames, leftKept)
              rightTree <- projected(join.right, rightNames, rightKept)
              leftKey <- place(leftKept, join.leftKey)
              rightKey <- place(rightKept, join.rightKey)
              others <- remapPairs(join.sides.others, leftKept, rightKept)
              moved = Moved(
                outputAt(leftW, rightW, join.rightKey, leftKept, rightKept),
                width,
                leftKept.size + rightKept.size - 1,
              )
              remapped <- remapPieces(pieces, moved)
            yield
              val names = (namesOf(leftNames, leftKept), namesOf(rightNames, rightKept))
              Tree.Chain(
                join.copy(
                  left = leftTree,
                  right = rightTree,
                  leftKey = leftKey,
                  rightKey = rightKey,
                  sides = JoinSides(Some(names), others),
                ),
                remapped,
              )
        }
      }

  /** Join-output ordinals `pieces` read, walking from the count back to the join. */
  private def readsOf(pieces: Vector[Piece], width: Int): Option[Set[Int]] =
    val widths = pieces.scanLeft(Option(width)) { (before, piece) =>
      before.flatMap(w => widthAfterPiece(piece, w))
    }
    widths.lastOption.flatten.flatMap { _ =>
      pieces.zip(widths.dropRight(1)).reverse.foldLeft(Option(Set.empty[Int])) { (acc, item) =>
        val (piece, before) = item
        acc.flatMap(need => before.flatMap(w => throughPiece(piece, w, need)))
      }
    }

  private def widthAfterPiece(piece: Piece, width: Int): Option[Int] = piece match
    case Piece.Narrow(steps) => Some(steps.foldLeft(width)(widthAfterStep))
    case _ => None

  private def widthAfterStep(width: Int, step: Step): Int = step match
    case Step.Filter(_, _) => width
    case Step.Project(spec) => spec.size
    case Step.Compute(_, _) => width + 1

  private def throughPiece(piece: Piece, width: Int, needed: Set[Int]): Option[Set[Int]] =
    piece match
      case Piece.Narrow(steps) => throughSteps(steps, width, needed)
      case _ => None

  private def throughSteps(steps: Vector[Step], width: Int, needed: Set[Int]): Option[Set[Int]] =
    val widths = steps.scanLeft(width)(widthAfterStep)
    steps.zip(widths).reverse.foldLeft(Option(needed)) { (acc, item) =>
      val (step, before) = item
      acc.flatMap(need =>
        step match
          case Step.Filter(column, _) =>
            if column < 0 || column >= before then None else Some(need + column)
          case Step.Compute(expr, _) =>
            val ops = ColumnExpr.operands(expr).toSet
            if ops.exists(ordinal => ordinal < 0 || ordinal >= before) then None
            else Some(need - before ++ ops)
          case Step.Project(spec) =>
            if need.exists(ordinal => ordinal < 0 || ordinal >= spec.size) then None
            else Some(need.flatMap(ordinal => spec.lift(ordinal).map(_._1))),
      )
    }

  /** The right input ordinal that is the `among`-th output column after the key is dropped. */
  private def rightInput(among: Int, rightKey: Int, rightW: Int): Option[Int] =
    val ordinal = among + (if among >= rightKey then 1 else 0)
    Option.when(ordinal >= 0 && ordinal < rightW && ordinal != rightKey)(ordinal)

  private def keptOrdinals(names: Vector[String], need: Set[Int]): Option[Vector[Int]] =
    val kept = need.toVector.sorted
    val chosen = kept.flatMap(names.lift)
    Option.when(
      kept.nonEmpty && chosen.size == kept.size && chosen.distinct.size == chosen.size &&
        chosen.forall(_.nonEmpty) && kept.forall(o => o >= 0 && o < names.size),
    )(kept)

  private def projected(
      tree: Tree,
      names: Vector[String],
      kept: Vector[Int],
  ): Option[Tree] =
    if kept.size == names.size then Some(tree)
    else
      val spec = kept.flatMap(ordinal => names.lift(ordinal).map(name => (ordinal, name)))
      if spec.size != kept.size then None else appendProject(tree, spec)

  private def appendProject(tree: Tree, spec: Vector[(Int, String)]): Option[Tree] = tree match
    case Tree.Scan(_) =>
      Some(Tree.Chain(tree, Vector(Piece.Narrow(Vector(Step.Project(spec))))))
    case Tree.Chain(input, pieces) if pieces.forall(isNarrow) =>
      pieces.lastOption match
        case Some(Piece.Narrow(steps)) =>
          val rest = pieces.dropRight(1) :+ Piece.Narrow(steps :+ Step.Project(spec))
          Some(Tree.Chain(input, rest))
        case _ =>
          Some(Tree.Chain(input, pieces :+ Piece.Narrow(Vector(Step.Project(spec)))))
    case _ => None

  private def isNarrow(piece: Piece): Boolean = piece match
    case Piece.Narrow(_) => true
    case _ => false

  private def place(kept: Vector[Int], ordinal: Int): Option[Int] =
    val at = kept.indexOf(ordinal)
    Option.when(at >= 0)(at)

  private def namesOf(names: Vector[String], kept: Vector[Int]): Vector[String] =
    kept.flatMap(names.lift)

  private def remapPairs(
      pairs: Vector[(Int, Int)],
      leftKept: Vector[Int],
      rightKept: Vector[Int],
  ): Option[Vector[(Int, Int)]] =
    pairs.foldLeft(Option(Vector.empty[(Int, Int)])) { (acc, pair) =>
      acc.flatMap { done =>
        val left = leftKept.indexOf(pair._1)
        val right = rightKept.indexOf(pair._2)
        if left < 0 || right < 0 then None else Some(done :+ (left, right))
      }
    }

  /** Old join-output ordinal to its place once each side keeps only `kept`, in that order. */
  private def outputAt(
      leftW: Int,
      rightW: Int,
      rightKey: Int,
      leftKept: Vector[Int],
      rightKept: Vector[Int],
  ): Int => Int =
    val rightKeyAt = rightKept.indexOf(rightKey)
    ordinal =>
      if ordinal < leftW then leftKept.indexOf(ordinal)
      else
        rightInput(ordinal - leftW, rightKey, rightW) match
          case Some(input) =>
            val at = rightKept.indexOf(input)
            if at < 0 || rightKeyAt < 0 then -1
            else leftKept.size + at - (if at > rightKeyAt then 1 else 0)
          case None => -1

  /** Where a column is, and the width before and after the next compute. */
  private final case class Moved(at: Int => Int, before: Int, now: Int)

  private def remapPieces(pieces: Vector[Piece], moved: Moved): Option[Vector[Piece]] =
    pieces
      .foldLeft(Option((Vector.empty[Piece], moved))) { (acc, piece) =>
        acc.flatMap { (done, here) =>
          piece match
            case Piece.Narrow(steps) =>
              remapSteps(steps, here).map { (next, after) =>
                (done :+ Piece.Narrow(next), after)
              }
            case _ => None
        }
      }
      .map(_._1)

  private def remapSteps(steps: Vector[Step], moved: Moved): Option[(Vector[Step], Moved)] =
    steps.foldLeft(Option((Vector.empty[Step], moved))) { (acc, step) =>
      acc.flatMap { (done, here) =>
        remapStep(step, here).map { (next, after) => (done :+ next, after) }
      }
    }

  private def remapStep(step: Step, moved: Moved): Option[(Step, Moved)] = step match
    case Step.Filter(column, compare) =>
      val at = moved.at(column)
      if at < 0 then None else Some((Step.Filter(at, compare), moved))
    case Step.Compute(expr, name) =>
      val ops = ColumnExpr.operands(expr)
      if ops.exists(ordinal => moved.at(ordinal) < 0) then None
      else
        val placed = ColumnExpr.mapOperands(expr, moved.at)
        val after = Moved(
          ordinal => if ordinal == moved.before then moved.now else moved.at(ordinal),
          moved.before + 1,
          moved.now + 1,
        )
        Some((Step.Compute(placed, name), after))
    case Step.Project(_) => None

  /** The rows of a tree of joins, or None when `tree` is not one. */
  def collect(tree: Tree, query: QueryContext): Option[Seq[Partition[ColumnSlice]]] =
    Option.when(joins(tree))(within(query)(run => run.collected(run.open(tree))))

  /**
   * Runs `tree` and the narrow and group pieces that `pieces` start with. Gives how many of the
   * pieces it ran, or None, with nothing read, when `tree` is not a tree of joins.
   */
  def fold(
      tree: Tree,
      pieces: Vector[Piece],
      query: QueryContext,
  ): Option[(Int, Seq[Partition[ColumnSlice]])] =
    Option.when(joins(tree))(within(query)(_.folded(tree, pieces)))

  private def within[A](query: QueryContext)(body: SpilledJoin => A): A =
    val run = new SpilledJoin(query)
    try body(run)
    finally run.close()

  private def narrow(pieces: Vector[Piece]): Boolean = pieces.forall {
    case Piece.Narrow(_) => true
    case _ => false
  }

  private def joins(tree: Tree): Boolean = tree match
    case Tree.Join(_, _, _, _, _, _, _, _) | Tree.Union(_, _) => true
    case Tree.Chain(input, pieces) => narrow(pieces) && joins(input)
    case _ => false

  /** Whether the rows of `tree` come out of a scan batch by batch. */
  private def streams(tree: Tree): Boolean = tree match
    case Tree.Scan(scan) =>
      scan.partitions match
        case parts: TableScanStream.ScanPartitions => parts.canFoldChunks
        case _ => false
    case Tree.Chain(input, pieces) => narrow(pieces) && streams(input)
    case join: Tree.Join =>
      streams(join.left) &&
      JoinRuntimePushdown.groupScanInfo(join.right, join.rightKey).isEmpty &&
      JoinRuntimePushdown.largeTable(join.right, join.rightKey, join.left).isEmpty
    case _ => false

  private[execution] def store(query: QueryContext): SpillStore =
    val conf = query.conf
    SpillStore.open(conf)

  /** Ends the files of `parts` and counts them. */
  private[execution] def published(
      parts: SpillParts,
      query: QueryContext,
  ): Vector[Option[SpillFile]] =
    SpillPublish.using("join") {
      val files = parts.finishAll()
      files.flatten.foreach(file => query.metrics.spillPublished(file.size))
      WideExchange.noteFiles(files.count(_.isDefined))
      files
    }
