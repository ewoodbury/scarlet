package com.ewoodbury.scarlet.columnar.internal

import java.util.Arrays

/**
 * Cuts a present-key side into sorted runs and reduces those runs to one file per side.
 *
 * Each morsel is sorted on its own and published to its own spill file, so one file is one sorted
 * run. A pass merges at most `fanIn` runs into new sorted run files; while a side has more than
 * one run, the next pass repeats. The shared counters and cursor helpers stay in
 * [[SortMergeRuns]], which calls into this file from its spill and outer paths.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object SortMergeRunWrites:

  /**
   * Cuts present rows into morsels, sorts each morsel, and publishes it. The buffer is one morsel.
   * The side is not assembled into a second sorted copy.
   */
  private[scarlet] def writeRuns(
      store: SpillStore,
      batch: ColumnBatch,
      batchSize: Int,
  ): Vector[SpillFile] =
    val keys = ColumnHash.int32At(batch, 0)
    val values = ColumnHash.int32At(batch, 1)
    require(keys.length == values.length, "key and value columns differ in length")
    val keyWords = keys.validity.words
    val valueWords = values.validity.words
    val rows = keys.length
    val bufKeys = new Array[Int](batchSize)
    val bufValues = new Array[Int](batchSize)
    val bufWords = Validity.allocate(batchSize)
    var filled = 0
    var row = 0
    var files = Vector.empty[SpillFile]
    while (row < rows) {
      if (Validity.isSet(keyWords, row)) then
        bufKeys(filled) = keys.values(row)
        if (Validity.isSet(valueWords, row)) then
          bufValues(filled) = values.values(row)
          Validity.setBit(bufWords, filled)
        else bufValues(filled) = 0
        filled += 1
        if (filled == batchSize) then
          files = files :+ publish(store, morselBatch(bufKeys, bufValues, bufWords, filled))
          Arrays.fill(bufWords, 0L)
          filled = 0
      row += 1
    }
    if (filled > 0) then
      files = files :+ publish(store, morselBatch(bufKeys, bufValues, bufWords, filled))
    files

  private[scarlet] def morselBatch(
      keys: Array[Int],
      values: Array[Int],
      words: Array[Long],
      filled: Int,
  ): ColumnBatch =
    val keyCopy = Arrays.copyOf(keys, filled)
    val valueCopy = Arrays.copyOf(values, filled)
    val validity = Validity.allocate(filled)
    var row = 0
    while (row < filled) {
      if (Validity.isSet(words, row)) then Validity.setBit(validity, row)
      row += 1
    }
    new ColumnBatch(
      SortMergeRuns.pairSchema,
      Vector(
        Int32Column.of(keyCopy, Validity.allValid(filled), filled),
        Int32Column.of(valueCopy, Validity.fromWords(validity, filled), filled),
      ),
      filled,
    )

  private[scarlet] def publish(store: SpillStore, morsel: ColumnBatch): SpillFile =
    val file = store.write(Vector(SortMerge.sortedPairs(morsel)))
    val _ = SortMergeRuns.filesWritten.incrementAndGet()
    file

  /**
   * Merges `runs` until one file remains. A single run is already that file. An empty side stays
   * empty. Each completed pass counts for [[mergePassesForTest]].
   */
  private[scarlet] def reduce(
      store: SpillStore,
      runs: Vector[SpillFile],
      fanIn: Int,
      batchSize: Int,
  ): Option[SpillFile] =
    if (runs.isEmpty) then None
    else
      var current = runs
      while (current.length > 1) {
        val pass = SortMergeRuns.mergePasses.get + 1L
        val merged = mergePass(store, current, fanIn, batchSize, pass)
        require(
          merged.length < current.length,
          s"sort-merge pass made no progress from ${current.length} runs",
        )
        current = merged
        val _ = SortMergeRuns.mergePasses.incrementAndGet()
      }
      current match
        case Vector(file) => Some(file)
        case other =>
          throw new IllegalStateException(s"sort-merge reduced to ${other.length} runs")

  private[scarlet] def mergePass(
      store: SpillStore,
      runs: Vector[SpillFile],
      fanIn: Int,
      batchSize: Int,
      pass: Long,
  ): Vector[SpillFile] =
    groupRuns(runs, fanIn).map { group =>
      group match
        case Vector(file) => file
        case many =>
          val merged = mergeGroup(store, many, batchSize, pass)
          // The inputs are consumed. Delete them now so initial and intermediate runs do not
          // coexist against `spillMaxFiles` and `spillMaxBytes`.
          many.foreach(_.delete())
          merged
    }

  private[scarlet] def groupRuns(runs: Vector[SpillFile], fanIn: Int): Vector[Vector[SpillFile]] =
    val groups = (runs.length + fanIn - 1) / fanIn
    Vector.tabulate(groups) { index =>
      val start = index * fanIn
      runs.slice(start, math.min(start + fanIn, runs.length))
    }

  /** K-way merge of at most `fanIn` sorted runs. The output file is one sorted run. */
  private[scarlet] def mergeGroup(
      store: SpillStore,
      files: Vector[SpillFile],
      batchSize: Int,
      pass: Long,
  ): SpillFile =
    val cursors = SortMergeRuns.openCursors(files)
    try
      val keys = new Array[Int](cursors.length)
      val heap = SortMergeRuns.openHeap(cursors, keys)
      val merged = store.writeStreaming(SortMergeRuns.pairSchema) { sink =>
        SortMergeRuns.failIfPass(pass)
        writeSorted(heap, keys, cursors, sink, batchSize)
      }
      val _ = SortMergeRuns.filesWritten.incrementAndGet()
      merged
    finally
      var id = 0
      while (id < cursors.length) {
        cursors(id).close()
        id += 1
      }

  private[scarlet] def writeSorted(
      heap: OrderedRunHeap,
      keys: Array[Int],
      cursors: Array[SortMergeRuns.RunCursor],
      sink: SpillBatchWriter,
      batchSize: Int,
  ): Unit =
    val bufKeys = new Array[Int](batchSize)
    val bufValues = new Array[Int](batchSize)
    val bufWords = Validity.allocate(batchSize)
    var filled = 0
    while (!heap.isEmpty) {
      val id = heap.pop()
      val cursor = cursors(id)
      bufKeys(filled) = cursor.key
      if (cursor.valuePresent) then
        bufValues(filled) = cursor.value
        Validity.setBit(bufWords, filled)
      else bufValues(filled) = 0
      filled += 1
      cursor.advance()
      if (cursor.ready) then
        keys(id) = cursor.key
        heap.push(id)
      if (filled == batchSize) then
        sink.write(morselBatch(bufKeys, bufValues, bufWords, filled))
        clearWords(bufWords, filled)
        filled = 0
    }
    if (filled > 0) then sink.write(morselBatch(bufKeys, bufValues, bufWords, filled))

  private[scarlet] def clearWords(words: Array[Long], filled: Int): Unit =
    val used = (filled + 63) >>> 6
    if (used > 0) then Arrays.fill(words, 0, used, 0L)
