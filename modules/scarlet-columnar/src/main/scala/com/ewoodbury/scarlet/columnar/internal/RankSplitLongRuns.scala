package com.ewoodbury.scarlet.columnar.internal

import java.util.Arrays

import RankRunsCore.{clearWords, closeCursors, openCursors, trimWords}

/**
 * Spills a long-pair rank split whose input does not fit in the budget. The gate, run writes, and
 * fan-in passes are [[RankRunsCore]]. Int-pair sorts use [[RankSplitRuns]] over the same budget.
 *
 * [[retainedBytes]] charges each non-empty input batch `rows * (8 + 8 + 1)` for the key, the
 * value, and one validity byte, plus [[HeaderAllowance]]. Validity is stored in bits; charging a
 * byte rounds it up. The in-memory split is [[RankSplitLong]] and runs use the long-pair spill
 * codec. A null key orders as zero. The run heap is [[OrderedRunHeapLong]]; this path stores the
 * effective key in the heap's key array before each push. `rows == 0` returns `partitions` empty
 * pair batches. An empty `batches` vector is rejected.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object RankSplitLongRuns
    extends RankRunsCore(
      "long sort rank-split spill write failed",
      "long sort rank-split spill failed",
      true,
    ):

  /** [[retainedBytes]] under its long-pair name. */
  private[scarlet] def retainedLongBytes(batches: Vector[ColumnBatch]): Long =
    retainedBytes(batches)

  protected def rowBytes(batch: ColumnBatch, rows: Int): Long = rows.toLong * (8L + 8L + 1L)

  protected def inMemory(
      batches: Vector[ColumnBatch],
      partitions: Int,
      parallelism: Int,
  ): Vector[ColumnBatch] =
    RankSplitLong.sortAndSplit(batches, partitions, parallelism)

  protected def inMemorySelected(
      selected: Vector[Selected],
      partitions: Int,
      parallelism: Int,
  ): Vector[ColumnBatch] =
    RankSplitLong.sortAndSplitSelected(selected, partitions, parallelism)

  protected def runSchema: Vector[LogicalType] = RankScatterLong.pairSchema

  protected def mergeGroup(
      store: SpillStore,
      files: Vector[SpillFile],
      batchSize: Int,
      pass: Long,
  ): SpillFile =
    val cursors = openCursors(files)(new RunCursor(_, _))
    try
      val keys = new Array[Long](cursors.length)
      val heap = new OrderedRunHeapLong(keys)
      var id = 0
      while (id < cursors.length) {
        if (cursors(id).ready) then
          keys(id) = cursors(id).effectiveKey
          heap.push(id)
        id += 1
      }
      val merged = store.writeStreaming(RankScatterLong.pairSchema) { sink =>
        failIfPass(pass)
        writeSorted(heap, keys, cursors, sink, batchSize)
      }
      recorded(merged)
    finally closeCursors(cursors)

  protected def scatter(file: SpillFile, rows: Int, partitions: Int): Vector[ColumnBatch] =
    val cursor = new RunCursor(0, file)
    try
      RankScatterLong.scatter(rows, partitions, () => cursor.ready) { sink =>
        val keyOn = cursor.keyPresent
        val valueOn = cursor.valuePresent
        sink.write(
          keyOn,
          if (keyOn) cursor.key else 0L,
          valueOn,
          if (valueOn) cursor.value else 0L,
        )
        cursor.advance()
      }
    finally cursor.close()

  private def writeSorted(
      heap: OrderedRunHeapLong,
      keys: Array[Long],
      cursors: Array[RunCursor],
      sink: SpillBatchWriter,
      batchSize: Int,
  ): Unit =
    val bufKeys = new Array[Long](batchSize)
    val bufValues = new Array[Long](batchSize)
    val bufKeyWords = Validity.allocate(batchSize)
    val bufValueWords = Validity.allocate(batchSize)
    var filled = 0
    while (!heap.isEmpty) {
      val id = heap.pop()
      val cursor = cursors(id)
      if (cursor.keyPresent) then
        bufKeys(filled) = cursor.key
        Validity.setBit(bufKeyWords, filled)
      else bufKeys(filled) = 0L
      if (cursor.valuePresent) then
        bufValues(filled) = cursor.value
        Validity.setBit(bufValueWords, filled)
      else bufValues(filled) = 0L
      filled += 1
      cursor.advance()
      if (cursor.ready) then
        keys(id) = cursor.effectiveKey
        heap.push(id)
      if (filled == batchSize) then
        sink.write(emitBatch(bufKeys, bufKeyWords, bufValues, bufValueWords, filled))
        clearWords(bufKeyWords, filled)
        clearWords(bufValueWords, filled)
        filled = 0
    }
    if (filled > 0) then
      sink.write(emitBatch(bufKeys, bufKeyWords, bufValues, bufValueWords, filled))

  private def emitBatch(
      keys: Array[Long],
      keyWords: Array[Long],
      values: Array[Long],
      valueWords: Array[Long],
      filled: Int,
  ): ColumnBatch =
    RankScatterLong.pairs(
      Arrays.copyOf(keys, filled),
      trimWords(keyWords, filled),
      Arrays.copyOf(values, filled),
      trimWords(valueWords, filled),
      filled,
    )

  /** A null key orders as zero and is not read from the payload. */
  private final class RunCursor(id: Int, file: SpillFile) extends RankRunsCore.Cursor(id, file):
    private var keys: Array[Long] = Array.emptyLongArray
    private var values: Array[Long] = Array.emptyLongArray

    def key: Long =
      live()
      keys(index)

    def effectiveKey: Long =
      if (keyPresent) key else 0L

    def value: Long =
      live()
      values(index)

    protected def install(batch: ColumnBatch): Unit =
      val keyColumn = ColumnHash.int64At(batch, 0)
      val valueColumn = ColumnHash.int64At(batch, 1)
      keys = keyColumn.values
      values = valueColumn.values
      installed(keyColumn.validity.words, valueColumn.validity.words, batch.length)
