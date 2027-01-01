package com.ewoodbury.scarlet.execution

import java.util.concurrent.atomic.AtomicLong

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * Bounded and streaming column evaluation for [[Executor]]: `take` over in-memory column scans
 * that stop after `n` surviving rows, and streamed scan chains evaluated piece by piece.
 */
private[execution] object ExecutorBounded:

  private val boundedInputRows = new AtomicLong(0L)

  /**
   * Input rows [[evalBoundedColumns]] fed to the narrow pipeline since the last reset. A sort,
   * aggregate, distinct, join, or window does not increment it.
   */
  private[execution] def boundedInputRowsForTest: Long = boundedInputRows.get

  private[execution] def resetBoundedInputRowsForTest(): Unit =
    val _ = boundedInputRows.set(0L)

  /**
   * `take` over an in-memory column scan. The scan stops after `n` surviving rows. A tree that
   * sorts, aggregates, or joins stays on the full collect.
   */
  private[execution] def boundedTake(
      op: PhysicalOp,
      n: Int,
      query: QueryContext,
  ): Option[Seq[Row]] =
    Executor.compiled(op).flatMap { tree =>
      val limited = tree match
        case Executor.Tree.Scan(scan) =>
          limitedScan(scan.partitions, Vector.empty, n)
        case Executor.Tree.Chain(Executor.Tree.Scan(scan), pieces) =>
          limitedScan(scan.partitions, pieces, n)
        case _ => None
      limited.map { (parts, pieces) =>
        Executor.scoped(query) {
          evalBoundedColumns(parts, pieces, query).iterator.flatMap { part =>
            WideColumnExchange
              .slicesOf(part)
              .flatMap(slice => rowsOf((slice.fields, slice.batch)))
          }.toSeq
        }
      }
    }

  /** A scan with `Limit(n)` appended, when its pieces stay bounded. */
  private def limitedScan(
      parts: Seq[Partition[?]],
      pieces: Vector[Executor.Piece],
      n: Int,
  ): Option[(Seq[Partition[?]], Vector[Executor.Piece])] =
    val limited = pieces :+ Executor.Piece.Limit(n, 0)
    if boundedColumns(parts, limited) then Some((parts, limited)) else None

  /** An in-memory column scan whose pieces cannot drop, add, or reorder rows except by limit. */
  private[execution] def boundedColumns(
      parts: Seq[Partition[?]],
      pieces: Vector[Executor.Piece],
  ): Boolean =
    // A streamed scan is one-shot. `forall` would consume it, so this path never touches one.
    !parts.isInstanceOf[StreamedPartitions] &&
      parts.nonEmpty &&
      parts.forall(_.data.isInstanceOf[WideColumns]) &&
      Executor.simpleStreamPieces(pieces) &&
      pieces.exists(_.isInstanceOf[Executor.Piece.Limit]) &&
      !pieces.exists(_.isInstanceOf[Executor.Piece.Unnest])

  /**
   * Reads an in-memory column scan in order and stops once `skip + count` surviving rows are in
   * hand. A filter counts survivors. A project or compute keeps every row, so only the prefix is
   * read. Sort, aggregate, distinct, join, and window are not this path.
   */
  private[execution] def evalBoundedColumns(
      parts: Seq[Partition[?]],
      pieces: Vector[Executor.Piece],
      query: QueryContext,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    val limitAt = pieces.indexWhere(_.isInstanceOf[Executor.Piece.Limit])
    val limitPiece =
      pieces.lift(limitAt).getOrElse(throw new IllegalStateException("expected a limit piece"))
    val (limitCount, limitSkip) = limitPiece match
      case Executor.Piece.Limit(count, skip) => (count, skip)
      case _ => throw new IllegalStateException("expected a limit piece")
    val before = pieces.take(limitAt).flatMap {
      case Executor.Piece.Narrow(steps) => steps
      case _ => Vector.empty[Executor.Step]
    }
    val after = pieces.drop(limitAt + 1)
    val cap = limitSkip.toLong + limitCount.toLong
    val got = new AtomicLong(0L)
    val acc = new java.util.ArrayList[Partition[WideColumnExchange.ColumnSlice]]()
    val drops = before.exists {
      case Executor.Step.Filter(_, _) => true
      case Executor.Step.Project(_) | Executor.Step.Compute(_, _) => false
    }
    val pending = parts.iterator
    while got.get() < cap && pending.hasNext do
      val slices = WideColumnExchange.slicesOf(pending.next()).iterator
      while got.get() < cap && slices.hasNext do
        pullBounded(slices.next(), before, drops, cap, got, acc)
    val collected = (0 until acc.size).map(index => acc.get(index)).toVector
    val bounded = limitSlices(
      if collected.isEmpty then Seq(Partition(Seq(emptyBounded(parts, before))))
      else collected,
      limitCount,
      limitSkip,
    )
    applySimplePieces(Vector(bounded), after, query)

  private def pullBounded(
      slice: WideColumnExchange.ColumnSlice,
      steps: Vector[Executor.Step],
      drops: Boolean,
      cap: Long,
      got: AtomicLong,
      acc: java.util.ArrayList[Partition[WideColumnExchange.ColumnSlice]],
  ): Unit =
    val spans =
      if drops then
        Range(0, slice.batch.length, NarrowPipeline.ChunkRows).iterator.map { from =>
          (from, math.min(slice.batch.length, from + NarrowPipeline.ChunkRows))
        }
      else
        val need = cap - got.get()
        val until =
          if need <= 0L then 0
          else math.min(slice.batch.length.toLong, need).toInt
        Iterator.single((0, until))
    while got.get() < cap && spans.hasNext do
      CancellationToken.checkCurrent()
      val (from, until) = spans.next()
      if until > from then
        val (fields, batch) = NarrowPipeline.run(slice.fields, slice.batch, steps, from, until)
        val _ = boundedInputRows.addAndGet((until - from).toLong)
        if batch.length > 0 then
          val _ = acc.add(Partition(Seq(WideColumnExchange.ColumnSlice(fields, batch))))
        val _ = got.addAndGet(batch.length.toLong)

  private def emptyBounded(
      parts: Seq[Partition[?]],
      steps: Vector[Executor.Step],
  ): WideColumnExchange.ColumnSlice =
    val schema = parts.headOption
      .map(part => WideColumnExchange.slicesOf(part).headOption.map(_.fields))
      .flatten
      .getOrElse(Vector.empty[ColumnField])
    val (fields, batch) =
      NarrowPipeline.run(schema, ColumnSlices.empty(schema), steps, 0, 0)
    WideColumnExchange.ColumnSlice(fields, batch)

  private def sliceOf(part: Partition[?]): WideColumnExchange.ColumnSlice =
    part.data match
      case columns: WideColumns =>
        WideColumnExchange.ColumnSlice(columns.fields, WideBatch.encode(columns))
      case _ => throw new IllegalStateException("a streamed scan batch must be wide columns")

  /** The decoded table of a scan's partition, which is what its memory is. */
  private[execution] def tableOf(part: Partition[?]): Option[WideColumns] = part.data match
    case table: WideColumns => Some(table)
    case _ => None

  private def emptySlice(schema: Vector[ColumnField]): WideColumnExchange.ColumnSlice =
    WideColumnExchange.ColumnSlice(schema, ColumnSlices.empty(schema))

  /** What `pieces` make of no rows of a scan. */
  private[execution] def emptyOf(
      schema: Vector[ColumnField],
      pieces: Vector[Executor.Piece],
  ): WideColumnExchange.ColumnSlice = applyNarrowPieces(emptySlice(schema), pieces)

  /** What `pieces` make of one batch of a streamed scan. */
  private[execution] def madeOf(
      part: Partition[?],
      pieces: Vector[Executor.Piece],
  ): WideColumnExchange.ColumnSlice = applyNarrowPieces(sliceOf(part), pieces)

  /** What `pieces`, which take each batch alone, make of `slice`. */
  private[execution] def applied(
      slice: WideColumnExchange.ColumnSlice,
      pieces: Vector[Executor.Piece],
  ): WideColumnExchange.ColumnSlice = applyNarrowPieces(slice, pieces)

  private def applyNarrowPieces(
      slice: WideColumnExchange.ColumnSlice,
      pieces: Vector[Executor.Piece],
  ): WideColumnExchange.ColumnSlice =
    pieces.foldLeft(slice) { (current, piece) =>
      piece match
        case Executor.Piece.Narrow(steps) =>
          val (fields, batch) =
            NarrowPipeline.run(current.fields, current.batch, steps, 0, current.batch.length)
          WideColumnExchange.ColumnSlice(fields, batch)
        case unnest: Executor.Piece.Unnest => unnested(current, unnest, 0, current.batch.length)
        case _ => current
    }

  /** Rows `[from, until)` of `slice`, with one row for each element of a list. */
  private def unnested(
      slice: WideColumnExchange.ColumnSlice,
      piece: Executor.Piece.Unnest,
      from: Int,
      until: Int,
  ): WideColumnExchange.ColumnSlice =
    val fields = WideFields
      .unnested(slice.fields, piece.column, piece.keep)
      .getOrElse(throw new IllegalStateException(s"${slice.fields} has no list ${piece.column}"))
    WideColumnExchange.ColumnSlice(
      fields,
      NestedAccess.unnest(slice.batch, piece.column, piece.keep, piece.outer, from, until),
    )

  private[execution] def unnestSlices(
      parts: Seq[Partition[WideColumnExchange.ColumnSlice]],
      piece: Executor.Piece.Unnest,
      query: QueryContext,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    query.memory.holder { held =>
      inPieces(parts, query) { (slice, from, until) =>
        val out = unnested(slice, piece, from, until)
        held.add(out.batch)
        out
      }.map(Partition(_))
    }

  private def applySimplePieces(
      parts: Seq[Partition[WideColumnExchange.ColumnSlice]],
      pieces: Vector[Executor.Piece],
      query: QueryContext,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    pieces.foldLeft(parts) { (current, piece) =>
      piece match
        case Executor.Piece.Narrow(steps) =>
          query.memory.holding(batchesOf(current)) {
            narrowSlices(current, steps, query)
          }
        case Executor.Piece.Limit(count, skip) =>
          query.memory.holding(batchesOf(current)) {
            Seq(limitSlices(current, count, skip))
          }
        case unnest: Executor.Piece.Unnest =>
          query.memory.holding(batchesOf(current))(unnestSlices(current, unnest, query))
        case _ => current
    }

  /** Gives what `pieces` make of each batch of `stream` to `use`, and keeps none of it. */
  private[execution] def eachSlice(
      stream: StreamedPartitions,
      pieces: Vector[Executor.Piece],
      query: QueryContext,
  )(use: WideColumnExchange.ColumnSlice => Unit): Unit =
    try
      stream.iterator.foreach { part =>
        query.memory.holding(tableOf(part).iterator) {
          val slice = applyNarrowPieces(sliceOf(part), pieces)
          query.memory.holding(Iterator.single(slice.batch))(use(slice))
        }
      }
    finally stream.close()

  private[execution] def evalStreamingChain(
      stream: StreamedPartitions,
      pieces: Vector[Executor.Piece],
      query: QueryContext,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    val limitAt = pieces.indexWhere(_.isInstanceOf[Executor.Piece.Limit])
    if limitAt < 0 then
      // Build the holders straight from the iterator. A `drained` vector kept beside them would
      // still reference every input partition until this method returns, so clearing a holder
      // would not release its input.
      @SuppressWarnings(Array("org.wartremover.warts.Var"))
      final class Slot(var part: Option[Partition[?]])

      query.memory.holder { held =>
        val slots = stream.iterator.map { part =>
          tableOf(part).foreach(held.add)
          new Slot(Some(part))
        }.toVector
        if slots.isEmpty then
          Seq(Partition(Seq(applyNarrowPieces(emptySlice(stream.schema), pieces))))
        else
          // The scheduler reads each holder once at dispatch, so clearing the holder after its
          // output exists lets the input batch be collected while later morsels still run.
          query.mapMorsels(
            slots,
            math.max(query.conf.threadPoolSize, 1),
          ) { (_, slot) =>
            slot.part match
              case Some(part) =>
                val slice = applyNarrowPieces(sliceOf(part), pieces)
                held.add(slice.batch)
                slot.part = None
                tableOf(part).foreach(held.drop)
                Partition(Seq(slice))
              case None => throw new IllegalStateException("streaming chain slot already consumed")
          }
      }
    else
      val limitPiece =
        pieces.lift(limitAt).getOrElse(throw new IllegalStateException("expected a limit piece"))
      val (limitCount, limitSkip) = limitPiece match
        case Executor.Piece.Limit(count, skip) => (count, skip)
        case _ => throw new IllegalStateException("expected a limit piece")
      val before = pieces.take(limitAt)
      val after = pieces.drop(limitAt + 1)
      val cap = limitSkip.toLong + limitCount.toLong
      val pulled = new AtomicLong(0L)
      val acc = new java.util.ArrayList[Partition[WideColumnExchange.ColumnSlice]]()
      val it = stream.iterator
      query.memory.holder { held =>
        while pulled.get() < cap && it.hasNext do
          val slice = applyNarrowPieces(sliceOf(it.next()), before)
          held.add(slice.batch)
          val _ = acc.add(Partition(Seq(slice)))
          val _ = pulled.addAndGet(slice.batch.length.toLong)
      }
      stream.close()
      val collected = (0 until acc.size).map(index => acc.get(index)).toVector
      val bounded = limitSlices(
        if collected.isEmpty then
          Seq(Partition(Seq(applyNarrowPieces(emptySlice(stream.schema), before))))
        else collected,
        limitCount,
        limitSkip,
      )
      applySimplePieces(Vector(bounded), after, query)

  private[execution] def batchesOf(
      parts: Seq[Partition[WideColumnExchange.ColumnSlice]],
  ): Iterator[ColumnBatch] = parts.iterator.flatMap(_.data.iterator).map(_.batch)

  /**
   * One task of a narrow stage: rows `[from, until)` of a scan table, or every slice of `part`
   * when `until` is negative. The task encodes its own input, so encoding stays parallel.
   */
  private final case class Rows(part: Partition[?], from: Int, until: Int)

  /** A narrow stage splits a scan table into pieces of at least this many rows. */
  /** The span floor of [[inPieces]]' piece policy; the pair fold cuts its stripes by it too. */
  private[execution] val PieceRows = 1 << 17

  /**
   * Runs `steps` as row-range tasks on the one scheduler. Each input partition's pieces come back
   * as that partition's slices, in row order, so the partition count does not change.
   */
  private[execution] def narrowSlices(
      inputs: Seq[Partition[?]],
      steps: Vector[Executor.Step],
      query: QueryContext,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    val parts = query.memory.holder { held =>
      inPieces(inputs, query) { (slice, from, until) =>
        val (fields, batch) = NarrowPipeline.run(slice.fields, slice.batch, steps, from, until)
        held.add(batch)
        WideColumnExchange.ColumnSlice(fields, batch)
      }.map(Partition(_))
    }
    if parts.nonEmpty then parts
    else
      inputs match
        case stream: StreamedPartitions =>
          val (fields, batch) =
            NarrowPipeline.run(stream.schema, ColumnSlices.empty(stream.schema), steps, 0, 0)
          Vector(Partition(Seq(WideColumnExchange.ColumnSlice(fields, batch))))
        case _ => parts

  /**
   * Applies `f` to row ranges of every input slice as tasks on the one scheduler. A scan table
   * splits so that the stage has about one piece per worker; other partitions are one task each.
   * Results come back grouped by input partition, in row order.
   */
  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf", "org.wartremover.warts.Any"))
  private[execution] def inPieces[B](inputs: Seq[Partition[?]], query: QueryContext)(
      f: (WideColumnExchange.ColumnSlice, Int, Int) => B,
  ): Seq[Vector[B]] =
    inputs match
      // A streamed scan is drained once into partitions, then folded on the scheduler exactly
      // like staged inputs: the fold itself is the parallel work, so folding each decoded batch
      // serially on the calling thread regressed SF1 against the staged path.
      case stream: StreamedPartitions =>
        query.memory.holder { held =>
          val parts = stream.iterator.map { part =>
            tableOf(part).foreach(held.add)
            part
          }.toVector
          // A table keeps its encoded form, which goes with it when this is done.
          inPiecesBatch(parts, query) { (slice, from, until) =>
            held.add(slice.batch)
            f(slice, from, until)
          }
        }
      case _ => inPiecesBatch(inputs, query)(f)

  private def inPiecesBatch[B](inputs: Seq[Partition[?]], query: QueryContext)(
      f: (WideColumnExchange.ColumnSlice, Int, Int) => B,
  ): Seq[Vector[B]] =
    val rows = inputs.iterator
      .map(_.data match
        case table: WideColumns => table.length.toLong
        case _ => 0L)
      .sum
    val span = math.max(PieceRows.toLong, rows / math.max(query.conf.threadPoolSize, 1) + 1)
    def whole(part: Partition[?]) =
      WideColumnExchange.slicesOf(part).map(slice => f(slice, 0, slice.batch.length))
    val split = inputs.exists(_.data match
      case table: WideColumns => table.length > span
      case _ => false)
    if !split then onScheduler(inputs, query)(whole).map(_.data.toVector)
    else
      val pieces = inputs.map { part =>
        part.data match
          case table: WideColumns if table.length > span =>
            Range(0, table.length, span.toInt).map(from =>
              Rows(part, from, math.min(table.length, from + span.toInt)),
            )
          case _ => Seq(Rows(part, 0, -1))
      }
      val done = onScheduler(pieces.flatten.map(piece => Partition(Seq(piece))), query) { task =>
        task.data.toSeq.flatMap {
          case Rows(part, _, until) if until < 0 => whole(part)
          case Rows(part, from, until) =>
            WideColumnExchange.slicesOf(part).map(slice => f(slice, from, until))
          case _ => Seq.empty[B]
        }
      }
      val ends = pieces.map(_.size).scanLeft(0)(_ + _)
      ends.zip(ends.drop(1)).map((start, end) => done.slice(start, end).flatMap(_.data).toVector)

  /** One stage of `tasks` on the one scheduler; `g` turns a task's input into its output. */
  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf", "org.wartremover.warts.Any"))
  private def onScheduler[B](tasks: Seq[Partition[?]], query: QueryContext)(
      g: Partition[?] => Seq[B],
  ): Seq[Partition[B]] =
    val stage = Stage.SingleOpStage[Any, B](task => Partition(g(task)))
    val info = StageBuilder.StageInfo(
      StageId(0),
      stage,
      Seq(StageBuilder.SourceInput(tasks)),
      isShuffleStage = false,
      wideOp = None,
      outputPartitioning = None,
    )
    val executor = new StageExecutor(query, new JoinExecutor(query), few(tasks))
    // Named erasure boundary: the stage above returns partitions of `B`.
    executor.executeStage(info, tasks, Map.empty).map(_.asInstanceOf[Partition[B]])

  /** A stage of at most this many rows takes less time than waking the threads of the pool. */
  private[execution] val FewRows = 4096

  /** Whether the tasks are known to have only a few rows between them, all held as columns. */
  private def few(tasks: Seq[Partition[?]]): Boolean =
    tasks.sizeIs <= FewRows && tasks.iterator
      .map(_.data match
        case table: WideColumns => table.length.toLong
        case slices: Seq[?] =>
          slices.iterator.map {
            case slice: WideColumnExchange.ColumnSlice => slice.batch.length.toLong
            case _ => Int.MaxValue.toLong
          }.sum
        case _ => Int.MaxValue.toLong)
      .sum <= FewRows

  private[execution] def limitSlices(
      parts: Seq[Partition[?]],
      count: Int,
      skip: Int,
  ): Partition[WideColumnExchange.ColumnSlice] =
    val slices = parts.iterator.flatMap(WideColumnExchange.slicesOf).toVector
    val fields = slices.headOption.map(_.fields).getOrElse(Vector.empty[ColumnField])
    val batch =
      if slices.isEmpty then new ColumnBatch(IndexedSeq.empty, IndexedSeq.empty, 0)
      else WideOrder.limit(slices.map(_.batch), count, skip)
    Partition(Seq(WideColumnExchange.ColumnSlice(fields, batch)))

  private[execution] def rowsOf(table: (Vector[ColumnField], ColumnBatch)): Vector[Row] =
    val (fields, batch) = table
    if fields.isEmpty || batch.length == 0 then Vector.empty
    else WideBatch.decode(batch, fields)
