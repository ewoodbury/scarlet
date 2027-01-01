package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.{SortKey, Texts}

/**
 * Sorts batches that do not fit the memory budget once more as keys and sorted rows. Pieces of the
 * input that fit are sorted into files, and [[SortRuns]] merges those. The rows and their order
 * are those of [[WideOrder.sort]].
 */
@SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.Null"))
private[execution] object SortSpill:

  /** Rows of a piece, and of a batch in a merge, at least, whatever the budget. */
  private val LeastRows = 256

  /**
   * The rows of `input` in order, in one or more batches. When files were needed, only the first
   * `limit` rows. `inMemory` sorts them all at once.
   */
  def sort(input: Vector[ColumnBatch], keys: Vector[SortKey], limit: Int, query: QueryContext)(
      inMemory: => ColumnBatch,
  ): Vector[ColumnBatch] =
    val rows = rowsOf(input)
    val estimate = retained(input)
    if !query.memory.enabled || rows == 0L then
      // The sorted rows go on using the texts of the input.
      val need = HeldBytes.ofRows(input.iterator) + orderBytes(input, keys)
      query.memory.withReservation(math.max(estimate, need))(Vector(inMemory))
    else
      val need = needOf(input, keys)
      val own = new SpillReservation(query.memory)
      try
        if own.fits(need) then Vector(inMemory)
        else if need <= query.memory.leastSpill then
          own.set(need)
          Vector(inMemory)
        else
          val results = new SpilledRows(query)
          try
            spill(input, keys, need, limit, own, query)(results.add)
            results.batches
          finally results.close()
      finally own.close()

  /** What the rows added so far take while they are sorted, with the sorted copy. */
  final class Cost(keys: Vector[SortKey]):
    private val held = new HeldBytes
    private val texts = new java.util.IdentityHashMap[Texts, Texts]
    private var rows = 0L
    private var strings = 0L

    def add(batch: ColumnBatch): Unit =
      held.add(batch)
      rows += batch.length
      strings += keyStrings(Vector(batch), keys, texts)

    def bytes: Long = 2L * held.total + rows * (9L * keys.size + 8L) + strings

  /**
   * Gives the first `limit` rows of `pieces` in order, a batch at a time. Each piece is sorted
   * into a file before the next is asked for. Whoever makes the pieces reserves what sorting them
   * takes.
   */
  def merged(
      pieces: Iterator[Vector[ColumnBatch]],
      schema: IndexedSeq[LogicalType],
      keys: Vector[SortKey],
      limit: Int,
      query: QueryContext,
  )(emit: ColumnBatch => Unit): Unit =
    val conf = query.conf
    val ahead = pieces.buffered
    val rows = ahead.headOption.fold(0L)(rowsOf)
    val own = new SpillReservation(query.memory)
    val batchRows = math.min(
      math.max(rows / conf.spillFanIn, LeastRows.toLong),
      math.max(conf.columnarBatchSize, 1).toLong,
    )
    try
      SpillPublish.using("sort") {
        SpillStore.withSpill(conf) { store =>
          val runs = new SortRuns(
            store,
            schema,
            keys,
            batchRows.toInt,
            0L,
            limit,
            file => query.metrics.spillPublished(file.size),
            own.set,
            () => query.token.foreach(_.throwIfCancelled()),
          )
          runs.sort(ahead, math.max(conf.threadPoolSize, 1), conf.spillFanIn)(emit)
        }
      }
    finally own.close()

  /** Sorts through files, and gives `emit` the rows a batch at a time, in order. */
  def each(input: Vector[ColumnBatch], keys: Vector[SortKey], query: QueryContext)(
      emit: ColumnBatch => Unit,
  ): Unit =
    val own = new SpillReservation(query.memory)
    try spill(input, keys, needOf(input, keys), Int.MaxValue, own, query)(emit)
    finally own.close()

  private def rowsOf(input: Vector[ColumnBatch]): Long = input.iterator.map(_.length.toLong).sum

  private def retained(input: Vector[ColumnBatch]): Long =
    val width = input.headOption.fold(0)(_.columns.size)
    WideOrderSpill.retainedBytes(math.min(rowsOf(input), Int.MaxValue.toLong).toInt, width)

  private def needOf(input: Vector[ColumnBatch], keys: Vector[SortKey]): Long =
    math.max(retained(input), HeldBytes.of(input.iterator) + orderBytes(input, keys))

  /** A value and a flag for each key of a row, two row numbers, and the strings of text keys. */
  private def orderBytes(input: Vector[ColumnBatch], keys: Vector[SortKey]): Long =
    val texts = new java.util.IdentityHashMap[Texts, Texts]
    rowsOf(input) * (9L * keys.size + 8L) + keyStrings(input, keys, texts)

  /** What the sort adds for text keys that are not in `texts`. It compares them as strings. */
  private def keyStrings(
      input: Vector[ColumnBatch],
      keys: Vector[SortKey],
      texts: java.util.IdentityHashMap[Texts, Texts],
  ): Long =
    input.iterator
      .flatMap(batch => keys.flatMap(key => batch.columns.lift(key.ordinal)).map((batch, _)))
      .collect {
        case (batch, column: DictUtf8Column) if texts.put(column.texts, column.texts) eq null =>
          column.texts.unmade(batch.length)
      }
      .sum

  private def spill(
      all: Vector[ColumnBatch],
      keys: Vector[SortKey],
      need: Long,
      limit: Int,
      own: SpillReservation,
      query: QueryContext,
  )(emit: ColumnBatch => Unit): Unit =
    val conf = query.conf
    val input = all.filter(_.length > 0)
    val rows = rowsOf(input)
    var want = need / 2L
    while want > query.memory.leastPart && !own.fits(want) do want /= 2L
    val share = math.ceil(rows.toDouble * want / need).toLong
    val runRows = math.min(math.max(share, LeastRows.toLong), Int.MaxValue.toLong).toInt
    val batchRows =
      math.min(math.max(runRows / conf.spillFanIn, LeastRows), math.max(conf.columnarBatchSize, 1))
    SpillPublish.using("sort") {
      SpillStore.withSpill(conf) { store =>
        val runs = new SortRuns(
          store,
          input.headOption.fold(Vector.empty[LogicalType])(_.schema.toVector),
          keys,
          batchRows,
          (need.toDouble / rows * runRows).toLong,
          limit,
          file => query.metrics.spillPublished(file.size),
          own.set,
          () => query.token.foreach(_.throwIfCancelled()),
        )
        runs.sort(cut(input, runRows), math.max(conf.threadPoolSize, 1), conf.spillFanIn)(emit)
      }
    }

  /** The input in pieces of `rows` rows, in order. A piece is copied when it is asked for. */
  private def cut(input: Vector[ColumnBatch], rows: Int): Iterator[Vector[ColumnBatch]] =
    val starts = input.scanLeft(0L)(_ + _.length)
    val total = starts.lastOption.getOrElse(0L)
    Iterator.iterate(0L)(_ + rows).takeWhile(_ < total).map { from =>
      val until = math.min(from + rows, total)
      input.iterator
        .zip(starts.iterator)
        .filter((batch, start) => start < until && start + batch.length > from)
        .map { (batch, start) =>
          val low = math.max(from - start, 0L).toInt
          val high = math.min(until - start, batch.length.toLong).toInt
          if low == 0 && high == batch.length then batch
          else ColumnBatches.copyRange(batch, low, high - low)
        }
        .toVector
    }
