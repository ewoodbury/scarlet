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
    val rows = input.iterator.map(_.length.toLong).sum
    val width = input.headOption.fold(0)(_.columns.size)
    val estimate = WideOrderSpill.retainedBytes(math.min(rows, Int.MaxValue.toLong).toInt, width)
    // A value and a flag for each key of a row, two row numbers, and the strings of text keys.
    val order = rows * (9L * keys.size + 8L) + keyStrings(input, keys)
    if !query.memory.enabled || rows == 0L then
      // The sorted rows go on using the texts of the input.
      val copy = HeldBytes.ofRows(input.iterator)
      query.memory.withReservation(math.max(estimate, copy + order))(Vector(inMemory))
    else
      val need = math.max(estimate, HeldBytes.of(input.iterator) + order)
      val own = new SpillReservation(query.memory)
      try
        if own.fits(need) then Vector(inMemory)
        else if need <= query.memory.leastSpill then
          own.set(need)
          Vector(inMemory)
        else spill(input.filter(_.length > 0), keys, rows, need, limit, own, query)
      finally own.close()

  /** What the sort adds for text keys, which it compares as strings. */
  private def keyStrings(input: Vector[ColumnBatch], keys: Vector[SortKey]): Long =
    val texts = new java.util.IdentityHashMap[Texts, Texts]
    input.iterator
      .flatMap(batch => keys.flatMap(key => batch.columns.lift(key.ordinal)).map((batch, _)))
      .collect {
        case (batch, column: DictUtf8Column) if texts.put(column.texts, column.texts) eq null =>
          column.texts.unmade(batch.length)
      }
      .sum

  private def spill(
      input: Vector[ColumnBatch],
      keys: Vector[SortKey],
      rows: Long,
      need: Long,
      limit: Int,
      own: SpillReservation,
      query: QueryContext,
  ): Vector[ColumnBatch] =
    val conf = query.conf
    var want = need / 2L
    while want > query.memory.leastPart && !own.fits(want) do want /= 2L
    val share = math.ceil(rows.toDouble * want / need).toLong
    val runRows = math.min(math.max(share, LeastRows.toLong), Int.MaxValue.toLong).toInt
    val batchRows =
      math.min(math.max(runRows / conf.spillFanIn, LeastRows), math.max(conf.columnarBatchSize, 1))
    val results = new Results(query)
    try
      SpillPublish.using("sort") {
        SpillStore.withSpill(
          SpillStore.directory(conf),
          conf.spillMaxFiles,
          conf.spillMaxBytes,
        ) { store =>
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
          runs.sort(cut(input, runRows), math.max(conf.threadPoolSize, 1), conf.spillFanIn)(
            results.add,
          )
        }
      }
      results.batches
    finally results.close()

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

  /** The merged rows, which cannot be written out again, so they stay reserved until the end. */
  private final class Results(query: QueryContext) extends AutoCloseable:
    private var made = Vector.empty[ColumnBatch]
    private val bytes = new HeldBytes
    private var reserved = 0L

    def add(batch: ColumnBatch): Unit =
      made = made :+ batch
      bytes.add(batch)
      val _ = query.memory.reserve(bytes.total - reserved)
      reserved = bytes.total

    def batches: Vector[ColumnBatch] = made

    def close(): Unit =
      val _ = query.memory.release(reserved)
      reserved = 0L
