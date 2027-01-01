package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.internal.{DecimalRules, FloatOrder, SortKey, TextRule}

/**
 * Sorted runs on disk and the merge that reads them back in order, one batch of each run at a
 * time. The order is that of [[WideOrder.sort]] over all rows: runs are sent in input order, and
 * rows with equal keys come from the earlier run first.
 *
 * Only the first `limit` rows are kept. `published` sees each finished file, and `check` throws
 * when the query was cancelled. `holds` hears what is in memory whenever it changes: `runBytes`
 * while a piece is sorted, and the batches being merged after that.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] final class SortRuns(
    store: SpillStore,
    schema: IndexedSeq[LogicalType],
    keys: Vector[SortKey],
    batchRows: Int,
    runBytes: Long,
    limit: Int,
    published: SpillFile => Unit,
    holds: Long => Unit,
    check: () => Unit,
):
  require(batchRows > 0, s"a run needs a positive batch size, got $batchRows")

  /**
   * Sorts each of `pieces`, which follow the input and hold a row each, and gives `emit` all rows
   * in order. Runs are merged while others are still written, so few files exist at once.
   */
  def sort(pieces: Iterator[Vector[ColumnBatch]], parallelism: Int, fanIn: Int)(
      emit: ColumnBatch => Unit,
  ): Unit =
    require(fanIn >= 2, s"a merge needs at least two runs at once, got $fanIn")
    // Each run with how often its rows were merged. The counts never rise from one to the next.
    var runs = Vector.empty[(SpillFile, Int)]
    pieces.foreach { piece =>
      var full = true
      while full do
        val tail = runs.takeRight(fanIn)
        full = tail.sizeIs == fanIn && tail.map(_._2).distinct.sizeIs == 1
        if full then
          val merges = tail.headOption.fold(0)(_._2)
          runs = runs.dropRight(fanIn) :+ (mergedFile(tail.map(_._1)), merges + 1)
      runs = runs :+ (write(piece, parallelism), 0)
    }
    merge(runs.map(_._1), fanIn)(emit)

  private def write(rows: Vector[ColumnBatch], parallelism: Int): SpillFile =
    holds(runBytes)
    // A few rows of many are found faster than all are sorted.
    val few = limit.toLong * SortRuns.RowsPerKept <= rows.iterator.map(_.length.toLong).sum
    val sorted =
      if few then WideOrder.top(rows, keys, limit, parallelism)
      else WideOrder.sort(rows, keys, parallelism)
    val kept = math.min(sorted.length, limit)
    val written = file { writer =>
      var from = 0
      while from < kept do
        check()
        val count = math.min(batchRows, kept - from)
        writer.write(ColumnBatches.copyRange(sorted, from, count))
        from += count
    }
    holds(0L)
    written

  /** Gives `emit` all rows of `runs` in order, and deletes the runs. */
  private def merge(runs: Vector[SpillFile], fanIn: Int)(emit: ColumnBatch => Unit): Unit =
    var left = runs
    while left.sizeIs > fanIn do
      // The last runs are the shortest. Just enough of them are merged for one more merge to do.
      val now = math.min(fanIn, left.size - fanIn + 1)
      left = left.dropRight(now) :+ mergedFile(left.takeRight(now))
    mergeOnce(left)(emit)

  private def mergedFile(group: Vector[SpillFile]): SpillFile =
    file(writer => mergeOnce(group)(writer.write))

  private def file(fill: SpillWriter => Unit): SpillFile =
    val writer = store.openPacked(schema)
    try
      fill(writer)
      val done =
        writer.finish().getOrElse(throw new IllegalStateException("a sorted run has no rows"))
      published(done)
      done
    finally writer.close()

  private def mergeOnce(runs: Vector[SpillFile])(emit: ColumnBatch => Unit): Unit =
    val cursors = runs.zipWithIndex.map((run, at) => new SortRuns.Cursor(run, at, keys))
    try
      cursors.foreach(_.load())
      new Merge(cursors.toArray, emit).run()
    finally
      cursors.foreach(_.close())
      holds(0L)
    runs.foreach(_.delete())

  private final class Merge(cursors: Array[SortRuns.Cursor], emit: ColumnBatch => Unit):
    // A heap of the runs that have rows left. The root has the next row.
    private val heap = cursors.filter(_.open)
    private var size = heap.length
    // The rows taken since the last batch went out: the run, and the row in its current batch.
    private val fromRun = new Array[Int](batchRows)
    private val fromRow = new Array[Int](batchRows)
    private var taken = 0
    private var sent = 0

    def run(): Unit =
      var at = size / 2 - 1
      while at >= 0 do
        sift(at)
        at -= 1
      hold()
      while size > 0 && sent + taken < limit do
        val next = heap(0)
        fromRun(taken) = next.index
        fromRow(taken) = next.row
        taken += 1
        if next.atLast then
          // Its batch is about to be replaced, so the rows taken from it go out first.
          flush()
          if sent < limit then
            if !next.load() then
              size -= 1
              heap(0) = heap(size)
            hold()
        else
          next.row += 1
          if taken == batchRows then flush()
        sift(0)
      flush()

    private def hold(): Unit = holds(cursors.iterator.map(_.bytes).sum)

    private def flush(): Unit =
      if taken > 0 then
        check()
        val used = cursors.filter(_.open)
        val starts = new Array[Int](cursors.length)
        var start = 0
        used.foreach { cursor =>
          starts(cursor.index) = start
          start = Math.addExact(start, cursor.batch.length)
        }
        val order = Array.tabulate(taken)(at => starts(fromRun(at)) + fromRow(at))
        emit(WideOrder.gather(used.iterator.map(_.batch).toVector, order))
        sent += taken
        taken = 0

    private def sift(from: Int): Unit =
      var at = from
      var done = false
      while !done do
        val left = 2 * at + 1
        val right = left + 1
        var first = at
        if left < size && heap(left).before(heap(first)) then first = left
        if right < size && heap(right).before(heap(first)) then first = right
        if first == at then done = true
        else
          val moved = heap(at)
          heap(at) = heap(first)
          heap(first) = moved
          at = first

private[scarlet] object SortRuns:

  /** A limit under one row in so many keeps the best rows instead of sorting all of them. */
  private val RowsPerKept = 4L

  /** The current batch of one run and the next row in it. */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private final class Cursor(run: SpillFile, val index: Int, keys: Vector[SortKey]):
    // Opened by the first load, so that a run that cannot be opened leaves the others to close.
    private lazy val batches = run.batches()
    private var opened = false
    private val descending = keys.iterator.map(_.descending).toArray
    private val nullsFirst = keys.iterator.map(_.nullsFirst).toArray
    private var columns = Array.empty[Column]
    private var current = Option.empty[ColumnBatch]
    var row: Int = 0
    var bytes: Long = 0L

    def open: Boolean = current.isDefined

    def batch: ColumnBatch =
      current.getOrElse(throw new IllegalStateException("a sorted run has no batch"))

    def atLast: Boolean = row + 1 >= batch.length

    /** Moves to the first row of the next batch. False at the end of the run. */
    def load(): Boolean =
      // The last batch is let go before the next one is read.
      current = None
      columns = Array.empty[Column]
      row = 0
      bytes = 0L
      opened = true
      if batches.hasNext then
        val next = batches.next()
        current = Some(next)
        columns = keys.iterator.map(key => ColumnKernel.columnAt(next, key.ordinal)).toArray
        bytes = HeldBytes.of(Iterator.single(next))
      open

    def before(other: Cursor): Boolean =
      var key = 0
      var order = 0
      while key < columns.length && order == 0 do
        order = compare(
          columns(key),
          row,
          other.columns(key),
          other.row,
          descending(key),
          nullsFirst(key),
        )
        key += 1
      if order != 0 then order < 0 else index < other.index

    def close(): Unit = if opened then batches.close()

  /** A null comes after every value in both directions, or before them with `nullsFirst`. */
  private[columnar] def compare(
      left: Column,
      leftRow: Int,
      right: Column,
      rightRow: Int,
      descending: Boolean,
      nullsFirst: Boolean = false,
  ): Int =
    val present = left.isValid(leftRow)
    if present != right.isValid(rightRow) then if present == nullsFirst then 1 else -1
    else if !present then 0
    else
      val order = values(left, leftRow, right, rightRow)
      if descending then -order else order

  private def values(left: Column, leftRow: Int, right: Column, rightRow: Int): Int =
    left match
      case a: DictUtf8Column =>
        right match
          case b: DictUtf8Column =>
            TextRule.compare(a.texts(a.codes(leftRow)), b.texts(b.codes(rightRow)))
          case _ => disagree()
      case a: Float64Column =>
        right match
          case b: Float64Column =>
            FloatOrder.compare(a.values(leftRow), b.values(rightRow))
          case _ => disagree()
      case a: DecimalColumn =>
        right match
          case b: DecimalColumn =>
            if a.isWide || b.isWide then Decimal128Expr.orderAt(a, leftRow, b, rightRow)
            else DecimalRules.compare(a.values(leftRow), a.scale, b.values(rightRow), b.scale)
          case _ => disagree()
      case a: BinaryColumn =>
        right match
          case b: BinaryColumn =>
            BinaryKey.compareBinary(
              a.bytes,
              a.offsets(leftRow),
              a.offsets(leftRow + 1),
              b.bytes,
              b.offsets(rightRow),
              b.offsets(rightRow + 1),
            )
          case _ => disagree()
      case a: UuidColumn =>
        right match
          case b: UuidColumn =>
            BinaryKey.compareUuid(
              a.msbs(leftRow),
              a.lssbs(leftRow),
              b.msbs(rightRow),
              b.lssbs(rightRow),
            )
          case _ => disagree()
      case _ => java.lang.Long.compare(number(left, leftRow), number(right, rightRow))

  private def number(column: Column, row: Int): Long = column match
    case c: Int32Column => c.values(row).toLong
    case c: Int64Column => c.values(row)
    case c: DateColumn => c.values(row).toLong
    case c: TimestampColumn => c.values(row)
    case c: TimeColumn => c.values(row)
    case other => throw new IllegalArgumentException(s"sort column is ${other.logicalType}")

  private def disagree(): Nothing =
    throw new IllegalArgumentException("sorted runs disagree on schema")
