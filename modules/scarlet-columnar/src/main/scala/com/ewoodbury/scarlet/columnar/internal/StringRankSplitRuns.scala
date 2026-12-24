package com.ewoodbury.scarlet.columnar.internal

import RankRunsCore.{clearWords, closeCursors, openCursors}

/**
 * Spills a string-pair rank split whose input does not fit in the budget. The gate, run writes,
 * and fan-in passes are [[RankRunsCore]].
 *
 * [[retainedStringBytes]] charges each non-empty input batch `rows * (8 + 4 + 4 + 1)` for a String
 * reference, a code, an int value, and one validity byte, plus [[StringHashCount.dictionaryBytes]]
 * (each dictionary entry once, including an entry no row uses), plus [[HeaderAllowance]]. A live
 * prefix is charged `count` rows plus the source dictionary [[StringRankSplit]] keeps on the
 * sorted prefix. An empty batch is zero, and its dictionary is not added. The estimate excludes
 * the String headers of dictionary entries, the output dictionaries, and the codec's buffers.
 *
 * The in-memory split is [[StringRankSplit]]. Runs use the dictionary-string spill codec:
 * validity, then the dictionary, then the codes. A null key stays null and orders as `""`; the
 * null payload is not read. `""` stays present. Each merged batch and each output partition has
 * its own dictionary. The run heap stores the effective string before each push. `rows == 0`
 * returns `partitions` fresh empty string-pair batches, including for an empty `batches` vector.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object StringRankSplitRuns
    extends RankRunsCore(
      "string sort rank-split spill write failed",
      "string sort rank-split spill failed",
      false,
    ):

  /** [[retainedBytes]] under its string-pair name. */
  private[scarlet] def retainedStringBytes(batches: Vector[ColumnBatch]): Long =
    retainedBytes(batches)

  protected def rowBytes(batch: ColumnBatch, rows: Int): Long =
    rows.toLong * (8L + 4L + 4L + 1L) + StringHashCount.dictionaryBytes(batch)

  protected def inMemory(
      batches: Vector[ColumnBatch],
      partitions: Int,
      parallelism: Int,
  ): Vector[ColumnBatch] =
    StringRankSplit.sortAndSplit(batches, partitions, parallelism)

  protected def inMemorySelected(
      selected: Vector[Selected],
      partitions: Int,
      parallelism: Int,
  ): Vector[ColumnBatch] =
    StringRankSplit.sortAndSplitSelected(selected, partitions, parallelism)

  protected def runSchema: Vector[LogicalType] = StringRankScatter.pairSchema

  protected def mergeGroup(
      store: SpillStore,
      files: Vector[SpillFile],
      batchSize: Int,
      pass: Long,
  ): SpillFile =
    val cursors = openCursors(files)(new RunCursor(_, _))
    try
      val keys = Array.fill(cursors.length)("")
      val heap = new OrderedRunHeapString(keys)
      var id = 0
      while (id < cursors.length) {
        if (cursors(id).ready) then
          keys(id) = cursors(id).effectiveKey
          heap.push(id)
        id += 1
      }
      val merged = store.writeStreaming(StringRankScatter.pairSchema) { sink =>
        failIfPass(pass)
        writeSorted(heap, keys, cursors, sink, batchSize)
      }
      recorded(merged)
    finally closeCursors(cursors)

  protected def scatter(file: SpillFile, rows: Int, partitions: Int): Vector[ColumnBatch] =
    val cursor = new RunCursor(0, file)
    try
      StringRankScatter.scatter(rows, partitions, () => cursor.ready) { sink =>
        val keyOn = cursor.keyPresent
        val valueOn = cursor.valuePresent
        sink.write(
          keyOn,
          if (keyOn) cursor.text else "",
          valueOn,
          if (valueOn) cursor.value else 0,
        )
        cursor.advance()
      }
    finally cursor.close()

  private def writeSorted(
      heap: OrderedRunHeapString,
      keys: Array[String],
      cursors: Array[RunCursor],
      sink: SpillBatchWriter,
      batchSize: Int,
  ): Unit =
    val bufTexts = new Array[String](batchSize)
    val bufValues = new Array[Int](batchSize)
    val bufKeyWords = Validity.allocate(batchSize)
    val bufValueWords = Validity.allocate(batchSize)
    var filled = 0
    while (!heap.isEmpty) {
      val id = heap.pop()
      val cursor = cursors(id)
      if (cursor.keyPresent) then
        bufTexts(filled) = cursor.text
        Validity.setBit(bufKeyWords, filled)
      else bufTexts(filled) = ""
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
        sink.write(emitBatch(bufTexts, bufKeyWords, bufValues, bufValueWords, filled))
        clearWords(bufKeyWords, filled)
        clearWords(bufValueWords, filled)
        filled = 0
    }
    if (filled > 0) then
      sink.write(emitBatch(bufTexts, bufKeyWords, bufValues, bufValueWords, filled))

  /** Interns one output batch. A null key is not interned. A missing value is not copied. */
  private def emitBatch(
      texts: Array[String],
      keyWords: Array[Long],
      values: Array[Int],
      valueWords: Array[Long],
      filled: Int,
  ): ColumnBatch =
    val gathering = new StringRankScatter.Sink(filled)
    var row = 0
    while (row < filled) {
      val keyOn = Validity.isSet(keyWords, row)
      val valueOn = Validity.isSet(valueWords, row)
      gathering.write(
        keyOn,
        if (keyOn) texts(row) else "",
        valueOn,
        if (valueOn) values(row) else 0,
      )
      row += 1
    }
    gathering.toBatch

  /** A null key orders as `""` and is not read from the dictionary. */
  private final class RunCursor(id: Int, file: SpillFile) extends RankRunsCore.Cursor(id, file):
    private var dictionary: Array[String] = Array.empty[String]
    private var codes: Array[Int] = Array.emptyIntArray
    private var values: Array[Int] = Array.emptyIntArray

    def text: String =
      live()
      dictionary(codes(index))

    def effectiveKey: String =
      if (keyPresent) text else ""

    def value: Int =
      live()
      values(index)

    protected def install(batch: ColumnBatch): Unit =
      val keyColumn = ColumnKernel.asUtf8(ColumnKernel.columnAt(batch, 0), 0)
      val valueColumn = ColumnHash.int32At(batch, 1)
      dictionary = keyColumn.dictionary
      codes = keyColumn.codes
      values = valueColumn.values
      installed(keyColumn.validity.words, valueColumn.validity.words, batch.length)
