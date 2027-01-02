package com.ewoodbury.scarlet.execution

import scala.collection.mutable.{ArrayBuffer, ArrayDeque}

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.{Partition, SortKey, StreamedPartitions, TextLeadGate}
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind, MemoryLimitExceededException}
import com.ewoodbury.scarlet.execution.Executor.{Piece, Tree}
import com.ewoodbury.scarlet.execution.WideColumnExchange.ColumnSlice

/**
 * Sorts the rows of a scan while it is read, for a sort or a window, when spilling is on. Rows are
 * held until they and what sorting them takes do not fit. Then they go to disk as one sorted run,
 * so the input need never be in memory as a whole. Rows that all fit are sorted as without this.
 * With a limit, rows that cannot be among the first are dropped every now and then.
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
        // An offset still has to see the rows it skips, and a tiny budget must spill them.
        val dropLead = pieces.lift(at + 1) match
          case Some(Piece.Limit(_, skip)) => skip == 0
          case _ => true
        val sorted = read(stream, before, keys, limit, query, dropLead) { parts =>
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
      dropLead: Boolean = true,
  )(inMemory: Slices => A)(spilled: Sorted => A): A =
    def body: A =
      try
        query.memory.holder { ahead =>
          val rows = new Rows(stream, pieces, keys, limit, query, ahead)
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
                    SortSpill
                      .merged(runs.map(_.map(_.batch)), head.batch.schema, keys, limit, query),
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
    if dropLead then
      leadSpec(stream.schema, pieces, keys, limit) match
        case Some(spec) => TextLeadGate.using(spec)(body)
        case None => body
    else body

  /**
   * Runs `body` while a top-n may drop values of its first key as a streamed scan is decoded.
   * [[read]] does this when spill folds the sort into the scan. A scan decoded before the sort,
   * which is the path with spill off, uses this so the same rows are dropped before their text is
   * hashed.
   */
  def decoding[A](inputs: Seq[Partition[?]], pieces: Vector[Piece])(body: => A): A =
    inputs match
      case stream: StreamedPartitions =>
        val at = pieces.indexWhere(piece => !alone(piece))
        val top = pieces.lift(at) match
          case Some(Piece.Top(keys, count)) if count > 0 =>
            pieces.lift(at + 1) match
              case Some(Piece.Limit(_, skip)) if skip > 0 => None
              case _ => Some((keys, count))
          case Some(Piece.Sort(keys)) =>
            pieces.lift(at + 1) match
              case Some(Piece.Limit(count, skip))
                  if skip == 0 && count >= 0 && count < Int.MaxValue =>
                Some((keys, count))
              case _ => None
          case _ => None
        top match
          case Some((keys, limit)) =>
            leadSpec(stream.schema, pieces.take(at), keys, limit) match
              case Some(spec) => TextLeadGate.using(spec)(body)
              case None => body
          case None => body
      case _ => body

  /**
   * The first key, when a top-n can drop values of that column while they are decoded. A null
   * sorts last unless `nullsFirst`, so a dropped value is absent only when nulls are last. A
   * computed key has no column in the file.
   */
  private def leadSpec(
      schema: Vector[ColumnField],
      pieces: Vector[Piece],
      keys: Vector[SortKey],
      limit: Int,
  ): Option[TextLeadGate.Spec] =
    // A filter in front of the sort still needs rows a better lead would drop.
    if limit <= 0 || limit > TextLeadGate.Most || hasFilter(pieces) then None
    else
      keys.headOption.filter(key => !key.nullsFirst) match
        case None => None
        case Some(key) =>
          sourceOrdinal(schema.length, pieces, key.ordinal).flatMap { at =>
            schema.lift(at).flatMap { field =>
              field.kind match
                case ColumnKind.Utf8 | ColumnKind.Date | ColumnKind.Int32 =>
                  Some(new TextLeadGate.Spec(field.name, limit, key.descending))
                case _ => None
            }
          }

  /** Whether a narrow step in front of the sort drops rows. */
  private def hasFilter(pieces: Vector[Piece]): Boolean =
    pieces.exists {
      case Piece.Narrow(steps) =>
        steps.exists {
          case Executor.Step.Filter(_, _) => true
          case _ => false
        }
      case _ => false
    }

  /** The scan column `ordinal` names after `pieces`, or none when a step builds the key. */
  private def sourceOrdinal(width: Int, pieces: Vector[Piece], ordinal: Int): Option[Int] =
    val steps = Vector.newBuilder[Executor.Step]
    var blocked = false
    pieces.foreach {
      case Piece.Narrow(found) => steps ++= found
      case _ => blocked = true
    }
    if blocked then None else walkBack(steps.result(), width, ordinal)

  private def walkBack(steps: Vector[Executor.Step], width: Int, ordinal: Int): Option[Int] =
    val found = steps.toArray
    val widths = new Array[Int](found.length + 1)
    widths(0) = width
    var at = 0
    while at < found.length do
      widths(at + 1) = found(at) match
        case Executor.Step.Project(spec) => spec.length
        case Executor.Step.Compute(_, _) => widths(at) + 1
        case Executor.Step.Filter(_, _) => widths(at)
      at += 1
    columnBefore(found, widths, found.length - 1, ordinal)

  private def columnBefore(
      steps: Array[Executor.Step],
      widths: Array[Int],
      at: Int,
      ordinal: Int,
  ): Option[Int] =
    if at < 0 then Some(ordinal)
    else
      steps(at) match
        case Executor.Step.Project(spec) =>
          spec.lift(ordinal) match
            case Some((from, _)) => columnBefore(steps, widths, at - 1, from)
            case None => None
        case Executor.Step.Compute(_, _) =>
          if ordinal >= widths(at) then None
          else columnBefore(steps, widths, at - 1, ordinal)
        case Executor.Step.Filter(_, _) => columnBefore(steps, widths, at - 1, ordinal)

  /** The rows of a scan in pieces that fit in memory while they are sorted. */
  private final class Rows(
      stream: StreamedPartitions,
      pieces: Vector[Piece],
      keys: Vector[SortKey],
      limit: Int,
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
    // So many rows at once are cut to the limit.
    private val most = math.max(limit.toLong * Rows.RowsPerKept, Rows.LeastRows)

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
      var cost = new SortSpill.Cost(keys)
      var rows = 0L
      var full = false
      cut = false
      while !full && !cut && more() do
        val slice = waiting.removeHead()
        cost.add(slice.batch)
        val first = taken.isEmpty
        // The cost has the batch in it. One that is taken in any case is not counted twice.
        if first then ahead.drop(slice.batch)
        if first && !own.fits(cost.bytes) then own.set(cost.bytes)
        if first || fits(cost.bytes) then
          taken += slice
          if !first then ahead.drop(slice.batch)
          rows += slice.batch.length
          if rows >= most then
            // Rows that the limit drops for certain make room for the next ones.
            val kept = WideOrder.top(taken.iterator.map(_.batch).toVector, keys, limit, workers)
            taken.clear()
            taken += ColumnSlice(slice.fields, kept)
            cost = new SortSpill.Cost(keys)
            cost.add(kept)
            own.set(cost.bytes)
            rows = kept.length.toLong
          cut = waiting.isEmpty && query.memory.free < reading
        else
          waiting.prepend(slice)
          full = true
      taken.toVector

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

    /** A limit is applied when there are this many times as many rows, and no fewer than these. */
    val RowsPerKept = 4L
    val LeastRows: Long = 1L << 19
