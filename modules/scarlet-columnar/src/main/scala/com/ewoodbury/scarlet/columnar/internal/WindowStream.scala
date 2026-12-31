package com.ewoodbury.scarlet.columnar.internal

import scala.collection.mutable.ArrayBuffer

import com.ewoodbury.scarlet.core.internal.*

/**
 * Windows over rows that come sorted by the partition keys and then the window keys, a batch at a
 * time. It gives what [[WideWindow.rank]] gives for all rows at once, and holds a few batches
 * however large a partition is. Only the calls and frames of [[WindowStream.refusal]] work.
 *
 * Some results need rows that come later: the size of the partition, or a frame that ends after
 * the row. When [[twice]] says so, all batches go to [[scan]] first, and then again, the same
 * ones, to [[add]].
 */
@SuppressWarnings(
  Array("org.wartremover.warts.Var", "org.wartremover.warts.MutableDataStructures"),
)
private[scarlet] final class WindowStream(
    partitions: Vector[Int],
    keys: Vector[SortKey],
    calls: Vector[WindowCall],
    frame: WindowFrame,
):
  import WindowStream.*

  private val partitionKeys = partitions.map(SortKey(_, descending = false))
  private val span = spanOf(frame)

  /** Rows after its own that a call reads. */
  private val ahead: Int = calls.iterator.map(_.fn).foldLeft(0) {
    case (most, WindowFn.Lead(_, offset, _, _)) => math.max(most, offset)
    case (most, _) => most
  }

  val twice: Boolean = calls.exists(call =>
    call.fn match
      case WindowFn.Ntile(_) | WindowFn.PercentRank | WindowFn.CumeDist |
          WindowFn.Lead(_, _, _, _) =>
        true
      case fn => framed(fn) && span != Span.Row,
  )

  /** Where the rows of one pass are. */
  private final class Pass:
    private var last = Option.empty[ColumnBatch]
    private var number = 0L
    private var rank = 0L
    private var dense = 0L
    val folds: Vector[Option[Fold]] = calls.map(call => foldOf(call))

    def next(batch: ColumnBatch): Places =
      val places = new Places(batch.length)
      val opens = new Edge(batch, last, partitionKeys)
      val turns = new Edge(batch, last, keys)
      var row = 0
      while row < batch.length do
        if last.isEmpty && row == 0 || opens.differs(row) then
          places.opens(row) = true
          places.turns(row) = true
          number = 1L
          rank = 1L
          dense = 1L
        else
          number += 1L
          if turns.differs(row) then
            places.turns(row) = true
            rank = number
            dense += 1L
        places.number(row) = number
        places.rank(row) = rank
        places.dense(row) = dense
        row += 1
      last = Some(batch)
      places

    /**
     * What each framed call gives for the rows of `batch`. A group that goes on after the batch
     * has in its rows here what it would be if it ended now.
     */
    def framedColumns(batch: ColumnBatch, places: Places): Vector[Option[Column]] =
      folds.map(_.map(_.run(batch, places, span)))

  // The first pass: what the partition and the peers that are open at the end of each batch come
  // to in the end. Most batches of a large group share one object.
  private val scanning = new Pass
  private val partitionEnds = new Ends(places => places.opens)
  private val peerEnds = new Ends(places => places.turns)

  def scan(batch: ColumnBatch): Unit =
    if batch.length > 0 then
      val places = scanning.next(batch)
      val made = scanning.framedColumns(batch, places)
      partitionEnds.note(places, made)
      peerEnds.note(places, made)

  def endScan(): Unit =
    partitionEnds.close()
    peerEnds.close()

  private val adding = new Pass
  private val waiting = new ArrayBuffer[ColumnBatch]
  private var waitingRows = 0L
  private var at = 0

  /** Takes the next batch. Gives `out` the batches that are done, with a column for each call. */
  def add(batch: ColumnBatch)(out: ColumnBatch => Unit): Unit =
    if batch.length > 0 then
      waiting += batch
      waitingRows += batch.length
      while waiting.headOption.exists(first => waitingRows - first.length >= ahead) do emit(out)

  def finish(out: ColumnBatch => Unit): Unit = while waiting.nonEmpty do emit(out)

  private def emit(out: ColumnBatch => Unit): Unit =
    val batch = waiting.remove(0)
    waitingRows -= batch.length
    val places = adding.next(batch)
    val framed = adding.framedColumns(batch, places)
    val rows = batch.length
    val partition = Option.when(twice)(partitionEnds.of(at))
    val peers = Option.when(twice)(peerEnds.of(at))
    lazy val sizes = lastOf(places.opens, places.number, partition.fold(0L)(_.number))
    val added = calls.zip(framed).zipWithIndex.map { case ((call, made), index) =>
      call.fn match
        case WindowFn.RowNumber => longs(places.number)
        case WindowFn.Rank => longs(places.rank)
        case WindowFn.DenseRank => longs(places.dense)
        case WindowFn.Ntile(buckets) =>
          longs(
            Array.tabulate(rows)(row =>
              WideWindow.tileBucket(places.number(row), sizes(row), buckets),
            ),
          )
        case WindowFn.PercentRank =>
          doubles(Array.tabulate(rows) { row =>
            if sizes(row) <= 1L then 0.0
            else (places.rank(row) - 1L).toDouble / (sizes(row) - 1L).toDouble
          })
        case WindowFn.CumeDist =>
          val ends = lastOf(places.turns, places.number, peers.fold(0L)(_.number))
          doubles(Array.tabulate(rows)(row => ends(row).toDouble / sizes(row).toDouble))
        case WindowFn.Lag(column, offset, default, _) =>
          lagged(batch, index, column, offset, default, places)
        case WindowFn.Lead(column, offset, default, _) =>
          led(batch, column, offset, default, places, sizes)
        case _ =>
          val column = made.getOrElse(throw new IllegalStateException(s"no window ${call.name}"))
          val (starts, end) = span match
            case Span.Partition => (places.opens, partition)
            case Span.Peers => (places.turns, peers)
            case Span.Row => (Array.emptyBooleanArray, None)
          end.flatMap(_.values.lift(index)).flatten.fold(column)(ended(column, starts, _))
    }
    at += 1
    out(new ColumnBatch(batch.schema ++ added.map(_.logicalType), batch.columns ++ added, rows))

  // The last rows of the columns that lags read, for each call.
  private val before = Array.fill(calls.size)(Option.empty[Column])

  private def lagged(
      batch: ColumnBatch,
      call: Int,
      ordinal: Int,
      offset: Int,
      default: Option[ColumnLiteral],
      places: Places,
  ): Column =
    val own = ColumnKernel.columnAt(batch, ordinal)
    val (all, shift) = behind(before(call), own)
    val picked = Array.tabulate(own.length)(row =>
      if places.number(row) > offset then shift + row - offset else -1,
    )
    val kept = math.min(offset, all.length)
    before(call) = Option.when(kept > 0)(rowsOf(all, all.length - kept, kept))
    WideWindowPicked.copyPicked(all, picked, default)

  private def led(
      batch: ColumnBatch,
      ordinal: Int,
      offset: Int,
      default: Option[ColumnLiteral],
      places: Places,
      sizes: Array[Long],
  ): Column =
    var need = offset
    val after = waiting.iterator
      .takeWhile(_ => need > 0)
      .map { next =>
        val own = ColumnKernel.columnAt(next, ordinal)
        val taken = math.min(need, next.length)
        need -= taken
        rowsOf(own, 0, taken)
      }
      .toVector
    val all = joined(ColumnKernel.columnAt(batch, ordinal) +: after)
    val picked = Array.tabulate(batch.length)(row =>
      if places.number(row) + offset <= sizes(row) then row + offset else -1,
    )
    WideWindowPicked.copyPicked(all, picked, default)

@SuppressWarnings(
  Array("org.wartremover.warts.Var", "org.wartremover.warts.MutableDataStructures"),
)
private[scarlet] object WindowStream:

  /** The rows that a frame covers, from the first one of the partition: until where. */
  private enum Span derives CanEqual:
    case Partition, Peers, Row

  /** A lag or lead further than this holds too many rows. */
  private val MostOffset = 65536

  /** Why these calls need a whole partition in memory, or None when they do not. */
  def refusal(calls: Vector[WindowCall], frame: WindowFrame): Option[String] =
    calls.map(_.fn).collectFirst {
      case fn @ (WindowFn.Lag(_, _, _, true) | WindowFn.Lead(_, _, _, true)) =>
        s"${fn.defaultName} with IGNORE NULLS"
      case WindowFn.Lag(_, offset, _, _) if offset > MostOffset => s"lag of $offset rows"
      case WindowFn.Lead(_, offset, _, _) if offset > MostOffset => s"lead of $offset rows"
      case fn if framed(fn) && !starts(frame) =>
        s"${fn.defaultName} over a frame that does not run from the start of the partition to " +
          "the current row or to the end"
    }

  private def starts(frame: WindowFrame): Boolean =
    (frame.start, frame.end) match
      case (
            WindowBound.UnboundedPreceding,
            WindowBound.CurrentRow | WindowBound.UnboundedFollowing,
          ) =>
        true
      case _ => false

  private def spanOf(frame: WindowFrame): Span =
    if WindowFrame.isWholePartition(frame) then Span.Partition
    else if WindowFrame.isRangeToCurrent(frame) then Span.Peers
    else Span.Row

  /** Whether the result of `fn` depends on the frame. */
  private def framed(fn: WindowFn): Boolean = fn match
    case WindowFn.Sum(_) | WindowFn.Min(_) | WindowFn.Max(_) | WindowFn.Count(_) |
        WindowFn.CountStar | WindowFn.Avg(_) | WindowFn.FirstValue(_, _) |
        WindowFn.LastValue(_, _) | WindowFn.NthValue(_, _, _) =>
      true
    case _ => false

  /** The rows of one batch: where partitions and peers start, and the numbers of each row. */
  private final class Places(rows: Int):
    val opens = new Array[Boolean](rows)
    val turns = new Array[Boolean](rows)
    val number = new Array[Long](rows)
    val rank = new Array[Long](rows)
    val dense = new Array[Long](rows)

  /** Tells rows whose keys differ from those of the row before, which may be in `last`. */
  private final class Edge(batch: ColumnBatch, last: Option[ColumnBatch], keys: Vector[SortKey]):
    private val own = keys.map(key => ColumnKernel.columnAt(batch, key.ordinal)).toArray
    private val from =
      last.fold(own)(prior => keys.map(key => ColumnKernel.columnAt(prior, key.ordinal)).toArray)
    private val fromRow = last.fold(0)(_.length - 1)

    def differs(row: Int): Boolean =
      var at = 0
      while at < own.length && same(own(at), if row == 0 then from(at) else own(at), row) do
        at += 1
      at < own.length

    private def same(column: Column, prior: Column, row: Int): Boolean =
      SortRuns.compare(prior, if row == 0 then fromRow else row - 1, column, row, false) == 0

  /** Finds where partitions start in sorted batches. */
  final class Cuts(partitions: Vector[Int]):
    private val keys = partitions.map(SortKey(_, descending = false))
    private var before = Option.empty[ColumnBatch]

    /** The last row of the next batch that starts a partition, or -1. The first row is one. */
    def last(batch: ColumnBatch): Int =
      val edge = new Edge(batch, before, keys)
      val first = if before.isEmpty then 0 else -1
      var row = batch.length - 1
      while row >= 0 && !(if row == 0 then first == 0 || edge.differs(0) else edge.differs(row)) do
        row -= 1
      if batch.length > 0 then before = Some(batch)
      row

  /** What a group came to when it ended: how many rows it had, and its framed results. */
  private final class End(val number: Long, val values: Vector[Option[Column]])

  /** For each batch, the end of the group that is open after its last row. */
  private final class Ends(starts: Places => Array[Boolean]):
    private val done = new ArrayBuffer[End]
    private var seen = 0
    private var last = Option.empty[End]

    def note(places: Places, made: Vector[Option[Column]]): Unit =
      val flags = starts(places)
      val first = flags.indexOf(true)
      if first == 0 then close()
      else if first > 0 then finish(endAt(places, made, first - 1))
      seen += 1
      last = Some(endAt(places, made, flags.length - 1))

    private def endAt(places: Places, made: Vector[Option[Column]], row: Int): End =
      new End(places.number(row), made.map(_.map(rowsOf(_, row, 1))))

    private def finish(end: End): Unit = while done.sizeIs < seen do done += end

    /** The group that is open now ended with the last batch. */
    def close(): Unit = last.foreach(finish)

    def of(batch: Int): End =
      done.lift(batch).getOrElse(throw new IllegalStateException("a window was not scanned"))

  /** One framed call, which goes on from batch to batch. */
  private sealed trait Fold:
    protected def open(batch: ColumnBatch): WideWindowWriters.Writer

    /** Takes what the next batch goes on from. `result` is what [[open]] gave its rows. */
    protected def close(result: Column): Unit

    final def run(batch: ColumnBatch, places: Places, span: Span): Column =
      val writer = open(batch)
      val ends = span match
        case Span.Partition => places.opens
        case _ => places.turns
      val rows = batch.length
      var start = 0
      while start < rows do
        if places.opens(start) then writer.reset()
        var end = start + 1
        if span != Span.Row then while end < rows && !ends(end) do end += 1
        var at = start
        while at < end do
          writer.add(at)
          at += 1
        at = start
        while at < end do
          writer.write(at)
          at += 1
        start = end
      val result =
        writer.column.getOrElse(throw new IllegalStateException("a window gives no column"))
      close(result)
      result

  private def foldOf(call: WindowCall): Option[Fold] = call.fn match
    case WindowFn.Min(column) => Some(new Extremum(column, minimum = true))
    case WindowFn.Max(column) => Some(new Extremum(column, minimum = false))
    case WindowFn.FirstValue(column, ignore) => Some(new Pick(column, 1, last = false, ignore))
    case WindowFn.NthValue(column, nth, ignore) =>
      Some(new Pick(column, nth, last = false, ignore))
    case WindowFn.LastValue(column, ignore) => Some(new Pick(column, 1, last = true, ignore))
    case fn if framed(fn) => Some(new Total(call))
    case _ => None

  private final class Total(call: WindowCall) extends Fold:
    private var prior = Option.empty[WideWindowWriters.Writer]

    protected def open(batch: ColumnBatch): WideWindowWriters.Writer =
      val writer = WideWindowWriters.writerOf(batch, call)
      prior.foreach(writer.resume)
      prior = Some(writer)
      writer

    protected def close(result: Column): Unit = ()

  /** The best value so far goes ahead of the rows of each batch. */
  private final class Extremum(ordinal: Int, minimum: Boolean) extends Fold:
    private var best = Option.empty[Column]

    protected def open(batch: ColumnBatch): WideWindowWriters.Writer =
      val (all, shift) = behind(best, ColumnKernel.columnAt(batch, ordinal))
      val inner = WideWindowExtremum.writer(all, all.length, minimum)
      if shift > 0 then inner.add(0)
      new WideWindowWriters.Writer:
        def reset(): Unit = inner.reset()
        def add(row: Int): Unit = inner.add(row + shift)
        def write(row: Int): Unit = inner.write(row + shift)
        def column: Option[Column] = inner.column.map(rowsOf(_, shift, batch.length))

    protected def close(result: Column): Unit =
      best = Some(rowsOf(result, result.length - 1, 1))

  /** The first, the last or the `nth` row of the frame. */
  private final class Pick(ordinal: Int, nth: Int, last: Boolean, ignoreNulls: Boolean)
      extends Fold:
    private var found = Option.empty[Column]
    private var all = Option.empty[Column]
    private var chosen = -1
    private var seen = 0L

    protected def open(batch: ColumnBatch): WideWindowWriters.Writer =
      val own = ColumnKernel.columnAt(batch, ordinal)
      val (source, shift) = behind(found, own)
      val picked = new Array[Int](batch.length)
      all = Some(source)
      chosen = if shift > 0 then 0 else -1
      new WideWindowWriters.Writer:
        def reset(): Unit =
          chosen = -1
          seen = 0L
        def add(row: Int): Unit =
          if !ignoreNulls || own.isValid(row) then
            seen += 1L
            if last || seen == nth then chosen = row + shift
        def write(row: Int): Unit = picked(row) = chosen
        def column: Option[Column] = Some(WideWindowPicked.copyPicked(source, picked, None))

    protected def close(result: Column): Unit =
      found = all.filter(_ => chosen >= 0).map(rowsOf(_, chosen, 1))
      all = None

  /** The number of the last row of the group of each row. The last group ends at `end`. */
  private def lastOf(starts: Array[Boolean], number: Array[Long], end: Long): Array[Long] =
    val out = new Array[Long](starts.length)
    var now = end
    var row = starts.length - 1
    while row >= 0 do
      out(row) = now
      if starts(row) && row > 0 then now = number(row - 1)
      row -= 1
    out

  /** `column` with `value` in the rows of its last group. */
  private def ended(column: Column, starts: Array[Boolean], value: Column): Column =
    val rows = column.length
    val from = math.max(starts.lastIndexOf(true), 0)
    val order = Array.tabulate(rows)(row => if row < from then row else rows)
    gathered(joined(Vector(column, value)), order)

  /** `own` with `before` ahead of it, and how many rows that adds. */
  private def behind(before: Option[Column], own: Column): (Column, Int) =
    before.fold((own, 0))(prior => (joined(Vector(prior, own)), prior.length))

  private def joined(columns: Vector[Column]): Column =
    columns match
      case Vector(single) => single
      case several => ColumnKernel.columnAt(ColumnBatches.concat(several.map(one)), 0)

  private def one(column: Column): ColumnBatch =
    new ColumnBatch(Vector(column.logicalType), Vector(column), column.length)

  /** A copy of some rows, which keeps no text of the others. */
  private def rowsOf(column: Column, from: Int, count: Int): Column =
    gathered(column, Array.tabulate(count)(from + _))

  private def gathered(column: Column, order: Array[Int]): Column =
    ColumnKernel.columnAt(WideOrder.gather(IndexedSeq(one(column)), order), 0)

  private def longs(values: Array[Long]): Column =
    Int64Column.of(values, Validity.allValid(values.length), values.length)

  private def doubles(values: Array[Double]): Column =
    Float64Column.of(values, Validity.allValid(values.length), values.length)
