package com.ewoodbury.scarlet.execution

import scala.collection.mutable.{ArrayBuffer, ArrayDeque}

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.ColumnField
import com.ewoodbury.scarlet.core.internal.{Partition, SortKey, StreamedPartitions}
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
          if rows.more() then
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
      waiting.nonEmpty

    /** As many rows as fit, and a batch at least when there is one. */
    def piece(): Vector[ColumnSlice] =
      own.set(0L)
      val taken = new ArrayBuffer[ColumnSlice]
      val cost = new SortSpill.Cost(keys)
      var full = false
      while !full && more() do
        val slice = waiting.removeHead()
        cost.add(slice.batch)
        if fits(cost.bytes, taken.isEmpty) then
          taken += slice
          ahead.drop(slice.batch)
        else
          waiting.prepend(slice)
          full = true
      taken.toVector

    private def fits(bytes: Long, first: Boolean): Boolean =
      own.fits(bytes) || (first || bytes <= query.memory.leastPart) && {
        own.set(bytes)
        true
      }

    def close(): Unit = own.close()
