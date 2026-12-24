package com.ewoodbury.scarlet.columnar.internal

import java.util.Arrays

import RankRunsCore.{clearWords, closeCursors, openCursors, trimWords}

/**
 * Spills an int-pair rank split whose input does not fit in the budget. The gate, run writes, and
 * fan-in passes are [[RankRunsCore]]. Long-pair sorts use [[RankSplitLongRuns]] over the same
 * budget.
 *
 * [[retainedBytes]] charges each non-empty input batch `rows * (4 + 4 + 1)` for the key, the
 * value, and one validity byte, plus [[HeaderAllowance]]. Validity is stored in bits; charging a
 * byte rounds it up. The in-memory split is [[RankSplit]] and runs use the int-pair spill codec. A
 * null key orders as zero. The run heap is [[OrderedRunHeap]]; this path stores the effective key
 * in the heap's key array before each push. `rows == 0` returns `partitions` empty pair batches.
 * An empty `batches` vector is rejected.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object RankSplitRuns
    extends RankRunsCore("rank-split spill write failed", "rank-split spill failed", true):

  protected def rowBytes(batch: ColumnBatch, rows: Int): Long = rows.toLong * (4L + 4L + 1L)

  protected def inMemory(
      batches: Vector[ColumnBatch],
      partitions: Int,
      parallelism: Int,
  ): Vector[ColumnBatch] =
    RankSplit.sortAndSplit(batches, partitions, parallelism)

  protected def inMemorySelected(
      selected: Vector[Selected],
      partitions: Int,
      parallelism: Int,
  ): Vector[ColumnBatch] =
    RankSplit.sortAndSplitSelected(selected, partitions, parallelism)

  protected def runSchema: Vector[LogicalType] = RankScatter.pairSchema

  protected def mergeGroup(
      store: SpillStore,
      files: Vector[SpillFile],
      batchSize: Int,
      pass: Long,
  ): SpillFile =
    val cursors = openCursors(files)(new RunCursor(_, _))
    try
      val keys = new Array[Int](cursors.length)
      val heap = new OrderedRunHeap(keys)
      var id = 0
      while (id < cursors.length) {
        if (cursors(id).ready) then
          keys(id) = cursors(id).effectiveKey
          heap.push(id)
        id += 1
      }
      val merged = store.writeStreaming(RankScatter.pairSchema) { sink =>
        failIfPass(pass)
        writeSorted(heap, keys, cursors, sink, batchSize)
      }
      recorded(merged)
    finally closeCursors(cursors)

  protected def scatter(file: SpillFile, rows: Int, partitions: Int): Vector[ColumnBatch] =
    val cursor = new RunCursor(0, file)
    try
      RankScatter.scatter(rows, partitions, () => cursor.ready) { sink =>
        val keyOn = cursor.keyPresent
        val valueOn = cursor.valuePresent
        sink.write(keyOn, if (keyOn) cursor.key else 0, valueOn, if (valueOn) cursor.value else 0)
        cursor.advance()
      }
    finally cursor.close()

  private def writeSorted(
      heap: OrderedRunHeap,
      keys: Array[Int],
      cursors: Array[RunCursor],
      sink: SpillBatchWriter,
      batchSize: Int,
  ): Unit =
    val bufKeys = new Array[Int](batchSize)
    val bufValues = new Array[Int](batchSize)
    val bufKeyWords = Validity.allocate(batchSize)
    val bufValueWords = Validity.allocate(batchSize)
    var filled = 0
    while (!heap.isEmpty) {
      val id = heap.pop()
      val cursor = cursors(id)
      if (cursor.keyPresent) then
        bufKeys(filled) = cursor.key
        Validity.setBit(bufKeyWords, filled)
      else bufKeys(filled) = 0
      if (cursor.valuePresent) then
        bufValues(filled) = cursor.value
        Validity.setBit(bufValueWords, filled)
      else bufValues(filled) = 0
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
      keys: Array[Int],
      keyWords: Array[Long],
      values: Array[Int],
      valueWords: Array[Long],
      filled: Int,
  ): ColumnBatch =
    RankScatter.pairs(
      Arrays.copyOf(keys, filled),
      trimWords(keyWords, filled),
      Arrays.copyOf(values, filled),
      trimWords(valueWords, filled),
      filled,
    )

  /** A null key orders as zero and is not read from the payload. */
  private final class RunCursor(id: Int, file: SpillFile) extends RankRunsCore.Cursor(id, file):
    private var keys: Array[Int] = Array.emptyIntArray
    private var values: Array[Int] = Array.emptyIntArray

    def key: Int =
      live()
      keys(index)

    def effectiveKey: Int =
      if (keyPresent) key else 0

    def value: Int =
      live()
      values(index)

    protected def install(batch: ColumnBatch): Unit =
      val keyColumn = ColumnHash.int32At(batch, 0)
      val valueColumn = ColumnHash.int32At(batch, 1)
      keys = keyColumn.values
      values = valueColumn.values
      installed(keyColumn.validity.words, valueColumn.validity.words, batch.length)
