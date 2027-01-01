package com.ewoodbury.scarlet.execution

import scala.collection.mutable.{ArrayBuffer, ArrayDeque}

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.{Partition, SortKey, StreamedPartitions}
import com.ewoodbury.scarlet.core.{ColumnField, MemoryLimitExceededException}
import com.ewoodbury.scarlet.execution.Executor.{Piece, Tree}
import com.ewoodbury.scarlet.execution.WideColumnExchange.ColumnSlice

/**
 * Sorts the rows of a scan while it is read, for a sort or a window, when spilling is on. Rows are
 * held until they and what sorting them takes do not fit. Then they go to disk as one sorted run,
 * so the input need never be in memory as a whole. Rows that all fit are sorted as without this.
 */
@SuppressWarnings(
  Array("org.wartremover.warts.Var", "org.wartremover.warts.MutableDataStructures"),
)
private[execution] object StreamedSort:

  type Slices = Seq[Partition[ColumnSlice]]

  /** Rows that did not fit. `each` gives them in order, and can be asked once. */
  final class Sorted(
      val fields: Vector[ColumnField],
      val schema: IndexedSeq[LogicalType],
      val each: (ColumnBatch => Unit) => Unit,
  )

  /** The sort that `pieces` of a scan come to, with how many of them it stands for. */
  def fold(input: Tree, pieces: Vector[Piece], query: QueryContext): Option[(Int, Slices)] =
    val at = pieces.indexWhere(!alone(_))
    val found = pieces.lift(at).collect {
      case Piece.Sort(keys) => (keys, Int.MaxValue)
      case Piece.Top(keys, count) if count > 0 => (keys, count)
    }
    found.zip(source(Tree.Chain(input, pieces.take(at)), query)).map {
      case ((keys, limit), (stream, before)) =>
        val sorted = read(stream, before, keys, limit, query) { parts =>
          query.memory.holding(ExecutorBounded.batchesOf(parts)) {
            if limit == Int.MaxValue then ColumnSort.run(parts, keys, query)
            else ColumnSort.top(parts, keys, limit, query)
          }
        } { sorted =>
          val results = new SpilledRows(query)
          try
            sorted.each(results.add)
            Seq(Partition(results.batches.map(ColumnSlice(sorted.fields, _))))
          finally results.close()
        }
        (at + 1, sorted)
    }

  /** Whether `piece` takes each batch alone. */
  def alone(piece: Piece): Boolean = piece match
    case _: Piece.Narrow | _: Piece.Unnest => true
    case _ => false

  /** A scan that `tree` reads, with what it does to each batch alone. */
  def source(tree: Tree, query: QueryContext): Option[(StreamedPartitions, Vector[Piece])] =
    def streamed(parts: Seq[Partition[?]], pieces: Vector[Piece]) = parts match
      case stream: StreamedPartitions if query.memory.enabled => Some((stream, pieces))
      case _ => None
    tree match
      case Tree.Scan(scan) => streamed(scan.partitions, Vector.empty)
      case Tree.Chain(Tree.Scan(scan), pieces) =>
        if pieces.forall(alone) then streamed(scan.partitions, pieces) else None
      case _ => None

  /**
   * Reads `stream`, and gives what `pieces` make of it to `inMemory` when it fits, or its first
   * `limit` rows in the order of `keys` to `spilled`.
   */
  def read[A](
      stream: StreamedPartitions,
      pieces: Vector[Piece],
      keys: Vector[SortKey],
      limit: Int,
      query: QueryContext,
  )(inMemory: Slices => A)(spilled: Sorted => A): A =
    try
      query.memory.holder { ahead =>
        val rows = new Rows(stream, pieces, keys, query, ahead)
        try
          val first = rows.piece()
          if rows.cut || rows.more() then
            val head = first.headOption.getOrElse(throw new IllegalStateException("no rows"))
            val runs = Iterator.single(first).concat(rows.rest)
            Right[Vector[ColumnSlice], A](
              spilled(
                new Sorted(
                  head.fields,
                  head.batch.schema,
                  SortSpill.merged(runs.map(_.map(_.batch)), head.batch.schema, keys, limit, query),
                ),
              ),
            )
          else Left[Vector[ColumnSlice], A](first)
        finally rows.close()
      } match
        case Right(done) => done
        case Left(Vector()) =>
          inMemory(Seq(Partition(Seq(ExecutorBounded.emptyOf(stream.schema, pieces)))))
        case Left(slices) => inMemory(slices.map(slice => Partition(Seq(slice))))
    finally stream.close()

  /** The rows of a scan in pieces that fit in memory while they are sorted. */
  private final class Rows(
      stream: StreamedPartitions,
      pieces: Vector[Piece],
      keys: Vector[SortKey],
      query: QueryContext,
      ahead: MemoryAccount#Holder,
  ) extends AutoCloseable:
    private val parts = stream.iterator
    private val own = new SpillReservation(query.memory)
    private val workers = math.max(query.conf.threadPoolSize, 1)
    private val waiting = new ArrayDeque[ColumnSlice]
    // The bytes of the largest batch so far. So many are read ahead that they fit.
    private var largest = 0L
    // What the scan took at most to make its first batches, while nothing was held here.
    private var reading = 0L
    private val before = query.memory.usedBytes

    /** Whether the last piece ended because the scan needs the room that is left. */
    var cut: Boolean = false

    /** The pieces that [[piece]] has not given. Each is let go when the next is asked for. */
    val rest: Iterator[Vector[ColumnSlice]] = new Iterator[Vector[ColumnSlice]]:
      def hasNext: Boolean =
        own.set(0L)
        more()
      def next(): Vector[ColumnSlice] = piece()

    /** Whether any row is left. */
    def more(): Boolean =
      while waiting.isEmpty && parts.hasNext do
        query.token.foreach(_.throwIfCancelled())
        val room = math.max(query.memory.free, 0L) / 8L
        val count = if largest == 0L then 1L else math.max(room / largest, 1L)
        val next = Vector.newBuilder[Partition[?]]
        var left = math.min(count, workers.toLong)
        while left > 0L && parts.hasNext do
          next += parts.next()
          left -= 1L
        val read = next.result()
        query.memory.holding(read.iterator.flatMap(ExecutorBounded.tableOf)) {
          query
            .mapMorsels(read, workers)((_, part) => ExecutorBounded.madeOf(part, pieces))
            .filter(_.batch.length > 0)
            .foreach { slice =>
              ahead.add(slice.batch)
              largest = math.max(largest, HeldBytes.of(Iterator.single(slice.batch)))
              waiting += slice
            }
        }
        if reading == 0L && largest > 0L then
          val most = math.max(query.memory.highWaterBytes - before, 0L)
          reading = math.min(most, Rows.BatchesRead * largest)
      waiting.nonEmpty

    /** As many rows as fit, and a batch at least when there is one. */
    def piece(): Vector[ColumnSlice] =
      own.set(0L)
      val taken = new ArrayBuffer[ColumnSlice]
      val cost = new SortSpill.Cost(keys)
      var full = false
      var forced = false
      cut = false
      // Reserves `slice`, cutting it when the reservation races other accounted bytes.
      def reserve(slice: ColumnSlice): ColumnSlice =
        var current = slice
        var guard = 0
        var done = false
        while !done do
          guard += 1
          val bytes = sortCost(current.batch)
          if own.fits(bytes) then done = true
          else if current.batch.length <= 1 || guard > 30 then
            own.set(bytes)
            forced = true
            done = true
          else
            try
              own.set(bytes)
              forced = true
              done = true
            catch
              case _: MemoryLimitExceededException =>
                val rows = math.max(current.batch.length / 2, 1)
                val (prefix, rest) = ColumnBatches.cut(current.batch, rows)
                // The tail waits, uncounted, until this prefix's reservation is released.
                waiting.prepend(ColumnSlice(current.fields, rest))
                current = ColumnSlice(current.fields, prefix)
        current

      while !full && !cut && more() do
        val pulled = waiting.removeHead()
        val first = taken.isEmpty
        // The cost has the batch in it. One that is taken in any case is not counted twice.
        val slice =
          if first then
            ahead.drop(pulled.batch)
            reserve(bounded(pulled))
          else pulled
        cost.add(slice.batch)
        if first || fits(cost.bytes) then
          taken += slice
          if !first then ahead.drop(slice.batch)
          // Decoding the next group peaks above the bytes it keeps: its arrays grow by doubling.
          // Past the spill budget the reservation stays until this piece is written, so another
          // group is not decoded beside it.
          val room = reading + reading / 2L
          val tight = reading > 0L && query.memory.free < room
          cut = waiting.isEmpty && (forced || tight)
        else
          waiting.prepend(slice)
          full = true
      taken.toVector

    /** What sorting `batch` reserves: the rows, twice, and the order beside them. */
    private def sortCost(batch: ColumnBatch): Long =
      val sorting = new SortSpill.Cost(keys)
      sorting.add(batch)
      sorting.bytes

    /**
     * `slice` when sorting it fits under the query limit. A larger batch is cut until a prefix
     * does, and the other rows stay queued. One row that still does not fit is left whole, so
     * reserving it raises the limit.
     */
    private def bounded(slice: ColumnSlice): ColumnSlice =
      query.memory.memoryLimitBytes match
        case Some(limit) if slice.batch.length > 1 && over(slice.batch, limit) =>
          var rows = slice.batch.length
          var chosen = Option.empty[ColumnBatch]
          var guard = 0
          while chosen.isEmpty && rows > 1 && guard < 30 do
            guard += 1
            rows = math.max(rows / 2, 1)
            if rows < slice.batch.length then
              val (prefix, rest) = ColumnBatches.cut(slice.batch, rows)
              // Queue the tail uncounted. Counting it beside the prefix passes the limit.
              if !over(prefix, limit) then
                waiting.prepend(ColumnSlice(slice.fields, rest))
                chosen = Some(prefix)
          chosen.fold(slice)(batch => ColumnSlice(slice.fields, batch))
        case _ => slice

    /** Whether sorting `batch` would pass `limit` on top of what is reserved now. */
    private def over(batch: ColumnBatch, limit: Long): Boolean =
      val used = query.memory.usedBytes
      used >= limit || sortCost(batch) > limit - used

    /** Too little for a file goes on past the spill budget, but not past a limit. */
    private def fits(bytes: Long): Boolean =
      own.fits(bytes) || bytes <= query.memory.leastPart && {
        try
          own.set(bytes)
          true
        catch case _: MemoryLimitExceededException => false
      }

    def close(): Unit = own.close()

  private object Rows:
    /** A scan is left room for so many batches at most. */
    val BatchesRead = 16L
