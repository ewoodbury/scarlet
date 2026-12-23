package com.ewoodbury.scarlet.columnar.internal

/**
 * Rank-split of int-pair or long-pair partitions, written once.
 *
 * Each input batch is one source partition. It is sorted by effective key: a present key orders by
 * its value, and a null key orders as zero. The null payload is not read. Ties keep input order,
 * so the total order is (effective key, partition index, row index).
 *
 * When every live key and value is present, each run is a stable LSD radix of the pair
 * ([[RadixPass]]) and the merge copies present payloads without a per-row validity branch. A null
 * key or a null value keeps the kind's index sort, which orders a null key as zero and leaves the
 * bit clear. The cross-run merge is a binary min-heap of run indexes, one cursor per input run,
 * not a linear scan of those cursors and not `Ordering`. A heap pop is logarithmic in the number
 * of runs. There is one run per input batch. A dense merge of one or two runs does not use the
 * heap. It has the same tie-break: the earlier run first. The heap stores at most one key per run,
 * including a run with no rows, which is never pushed.
 *
 * The row at global rank `r` is written into output partition `r * partitions / rows` (see
 * [[RankBounds]]). Output partition `i` is sorted. Sizes differ by at most one. The last effective
 * key of a non-empty partition is at most the first effective key of the next non-empty partition.
 *
 * A null key stays a null key. A null value stays null. Validity bits are copied. Payloads are
 * copied only when the bit is set.
 *
 * During the merge the retained batches are one sorted batch per input run plus the output
 * batches. A run of length 0 or 1 reuses its input batch. A longer run is a fresh batch, and its
 * index array and merge buffer are dropped when that batch is published. At most `parallelism`
 * runs are sorted at once, so those transient buffers are bounded by `parallelism`. The caller may
 * still hold the input vector. No per-row object is allocated.
 *
 * `rows == 0` returns `partitions` empty pair batches and does not sort. `partitions <= 0`,
 * `parallelism <= 0`, and an empty `batches` vector are rejected.
 *
 * `sortAndSplitSelected` sorts the live prefix of each [[Selected]] and publishes a dense batch of
 * `count` rows. An empty prefix is an empty run. A dense prefix is copied first. `finishSelected`
 * runs [[RadixPass]] on those arrays, using them as the ping-pong source, and then merges. The
 * radix scratch is allocated in that second step, so a caller that drops the selections after
 * `stageSelected` does not keep the source batches beside the scratch or the merge.
 */
/**
 * The primitive pieces of one rank-split kind: its key type, column, heap, scatter sink, radix
 * sort, and index sort. [[RankSplit]] (int pairs) and [[RankSplitLong]] (long pairs) are the two
 * kinds; each one is itself the kind object it hands to [[RankSplitCore]].
 *
 * Every member is called from an `inline` body in [[RankSplitCore]] whose kind parameter has the
 * kind object's singleton type, so each call resolves to that object's own method with primitive
 * signatures (no boxing, one receiver). Hot primitives are `inline def` overrides in the kinds.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] abstract class RankSplitCore[K]:
  type Col
  type Heap
  type Sink

  def emptyPairs: ColumnBatch
  def emptyPrefix: RankSplitCore.Prefix[K]
  inline def zero: K
  inline def lessEq(left: K, right: K): Boolean
  def newArray(size: Int): Array[K]
  def copyOf(source: Array[K], size: Int): Array[K]
  def columnAt(batch: ColumnBatch, ordinal: Int): Col
  def arrayOf(column: Col): Array[K]
  def validityOf(column: Col): Validity
  def lengthOf(column: Col): Int
  def typeName: String
  def radix(keys: Array[K], values: Array[K], rows: Int): ColumnBatch
  def pairs(
      keys: Array[K],
      keyWords: Array[Long],
      values: Array[K],
      valueWords: Array[Long],
      rows: Int,
  ): ColumnBatch
  def sortIndices(keys: Array[K], keyWords: Array[Long], order: Array[Int]): Unit
  def newHeap(keys: Array[K]): Heap
  def push(heap: Heap, id: Int): Unit
  def pop(heap: Heap): Int
  def isEmpty(heap: Heap): Boolean
  def scatter(rows: Int, partitions: Int, ready: () => Boolean)(
      write: Sink => Unit,
  ): Vector[ColumnBatch]
  inline def write(sink: Sink, keyPresent: Boolean, key: K, valuePresent: Boolean, value: K): Unit

  /** Counts merges for a kind that exposes test counters. `live` is the non-empty run count. */
  def countMerge(live: Int): Unit

  // The hot loops. Each kind defines these as one-line expansions of the bodies below, so each
  // stays its own method per kind.
  def sortBatch(batch: ColumnBatch): ColumnBatch
  def sortSelected(selected: Selected): ColumnBatch
  def sortBatchDense(batch: ColumnBatch): ColumnBatch
  def copyPrefix(selected: Selected): RankSplitCore.Prefix[K]
  def radixPrefix(prefix: RankSplitCore.Prefix[K]): ColumnBatch
  def rowsPresent(keys: Col, values: Col, ids: Array[Int], count: Int): Boolean
  def gather(keys: Col, values: Col, order: Array[Int]): ColumnBatch
  def sliceOne(
      opened: Array[RankSplitCore.Run[K]],
      rows: Int,
      partitions: Int,
  ): Vector[ColumnBatch]
  def mergeTwo(
      opened: Array[RankSplitCore.Run[K]],
      rows: Int,
      partitions: Int,
  ): Vector[ColumnBatch]
  def mergeHeap(
      opened: Array[RankSplitCore.Run[K]],
      rows: Int,
      partitions: Int,
  ): Vector[ColumnBatch]
  def pushRun(
      heap: Heap,
      keys: Array[K],
      opened: Array[RankSplitCore.Run[K]],
      cursors: Array[Int],
      id: Int,
  ): Unit
  def merge(
      runs: Vector[ColumnBatch],
      rows: Int,
      partitions: Int,
  ): Vector[ColumnBatch]

  final def sortAndSplit(
      batches: Vector[ColumnBatch],
      partitions: Int,
      parallelism: Int,
  ): Vector[ColumnBatch] =
    require(partitions > 0, s"numPartitions must be positive, got $partitions")
    require(parallelism > 0, s"parallelism must be positive, got $parallelism")
    require(batches.nonEmpty, "sortAndSplit needs at least one batch")
    val rows = rowCount(batches)
    if (rows == 0) then
      batches.foreach(batch => checkedPair(batch))
      Vector.fill(partitions)(emptyPairs)
    else if (densePairs(batches)) then
      val sorted = MorselScheduler.map(batches, parallelism)((_, b) => sortBatchDense(b))
      halved(sorted, rows, partitions, parallelism)(mergeDense)
    else
      val sorted = MorselScheduler.map(batches, parallelism)((_, b) => sortBatch(b))
      halved(sorted, rows, partitions, parallelism)(merge)

  /**
   * More than two non-empty runs on two or more workers merge as two halves at once, each into one
   * batch, and then those two without the heap. The earlier half holds the earlier runs, so ties
   * keep (run, row) order. Otherwise one merge.
   */
  private def halved(sorted: Vector[ColumnBatch], rows: Int, partitions: Int, parallelism: Int)(
      merging: (Vector[ColumnBatch], Int, Int) => Vector[ColumnBatch],
  ): Vector[ColumnBatch] =
    val live = sorted.filter(_.length > 0)
    if live.size <= 2 || parallelism < 2 then merging(sorted, rows, partitions)
    else
      val (low, high) = live.splitAt(live.size / 2)
      val halves = MorselScheduler.map(Vector(low, high), parallelism) { (_, half) =>
        merging(half, rowCount(half), 1).headOption.getOrElse(emptyPairs)
      }
      merging(halves, rows, partitions)

  final def sortAndSplitSelected(
      selected: Vector[Selected],
      partitions: Int,
      parallelism: Int,
  ): Vector[ColumnBatch] =
    require(partitions > 0, s"numPartitions must be positive, got $partitions")
    require(parallelism > 0, s"parallelism must be positive, got $parallelism")
    require(selected.nonEmpty, "sortAndSplitSelected needs at least one batch")
    finishSelected(stageSelected(selected, parallelism), partitions)

  private[scarlet] final def stageSelected(
      selected: Option[Vector[Selected]],
      parallelism: Int,
  ): RankSplitCore.SelectedRun[K] =
    selected match
      case Some(parts) => stageSelected(parts, parallelism)
      case None =>
        throw new IllegalArgumentException("sortAndSplitSelected needs at least one batch")

  /**
   * Copy each live prefix. A dense prefix is key and value arrays of `count` rows, not a sorted
   * batch. A prefix that is not dense is already a sorted batch. The selections are not retained.
   */
  private[scarlet] final def stageSelected(
      selected: Vector[Selected],
      parallelism: Int,
  ): RankSplitCore.SelectedRun[K] =
    require(parallelism > 0, s"parallelism must be positive, got $parallelism")
    require(selected.nonEmpty, "sortAndSplitSelected needs at least one batch")
    val rows = selectedRows(selected)
    if (rows == 0) then
      selected.foreach(one => checkedPair(one.batch))
      new RankSplitCore.EmptyRun[K]
    else if (selected.forall(one => selectionPresent(one))) then
      val prefixes = MorselScheduler.map(selected, parallelism)((_, one) => copyPrefix(one))
      new RankSplitCore.DenseRun(prefixes, rows, parallelism)
    else
      val sorted = MorselScheduler.map(selected, parallelism)((_, one) => sortSelected(one))
      new RankSplitCore.SparseRun[K](sorted, rows)

  /**
   * Sort staged dense prefixes and merge. [[RadixPass]] ping-pongs the gathered arrays with its
   * scratch. Those arrays are the only run storage. Sparse runs are merged as they were staged.
   */
  private[scarlet] final def finishSelected(
      staged: RankSplitCore.SelectedRun[K],
      partitions: Int,
  ): Vector[ColumnBatch] =
    require(partitions > 0, s"numPartitions must be positive, got $partitions")
    staged match
      case _: RankSplitCore.EmptyRun[K] =>
        Vector.fill(partitions)(emptyPairs)
      case dense: RankSplitCore.DenseRun[K] =>
        val sorted = MorselScheduler.map(dense.prefixes, dense.parallelism) { (_, prefix) =>
          radixPrefix(prefix)
        }
        halved(sorted, dense.rows, partitions, dense.parallelism)(mergeDense)
      case sparse: RankSplitCore.SparseRun[K] =>
        merge(sparse.runs, sparse.rows, partitions)

  final def selectedRows(selected: Vector[Selected]): Int =
    val total = selected.iterator.map(_.count.toLong).sum
    require(total <= Int.MaxValue.toLong, s"sortAndSplitSelected input reached $total rows")
    total.toInt

  final def rowCount(batches: Vector[ColumnBatch]): Int =
    val total = batches.iterator.map(_.length.toLong).sum
    require(total <= Int.MaxValue.toLong, s"sortAndSplit input reached $total rows")
    total.toInt

  /** True when every live key and value is present, so [[RadixPass]] may sort the pairs. */
  final def densePairs(
      batches: Vector[ColumnBatch],
  ): Boolean =
    batches.forall { batch =>
      val (keys, values) = checkedPair(batch)
      Validity.livePresent(validityOf(keys), batch.length) &&
      Validity.livePresent(validityOf(values), batch.length)
    }

  /** True when every selected key and value is present. A dropped null does not disqualify. */
  final def selectionPresent(
      selected: Selected,
  ): Boolean =
    val count = selected.count
    if (count == 0) then true
    else
      val (keys, values) = checkedPair(selected.batch)
      if (
          Validity.livePresent(validityOf(keys), selected.batch.length) &&
          Validity.livePresent(validityOf(values), selected.batch.length)
        )
      then true
      else rowsPresent(keys, values, selected.rows, count)

  private[columnar] inline def rowsPresentBody(
      keys: Col,
      values: Col,
      ids: Array[Int],
      count: Int,
  ): Boolean =
    val keyWords = validityOf(keys).words
    val valueWords = validityOf(values).words
    var slot = 0
    var dense = true
    while (slot < count && dense) {
      val row = ids(slot)
      dense = Validity.isSet(keyWords, row) && Validity.isSet(valueWords, row)
      slot += 1
    }
    dense

  private[columnar] inline def sortBatchDenseBody(
      batch: ColumnBatch,
  ): ColumnBatch =
    val rows = batch.length
    if (rows <= 1) then batch
    else
      val (keys, values) = checkedPair(batch)
      val copiedKeys = copyOf(arrayOf(keys), rows)
      val copiedValues = copyOf(arrayOf(values), rows)
      radix(copiedKeys, copiedValues, rows)

  private def newPrefix(keys: Array[K], values: Array[K], count: Int): RankSplitCore.Prefix[K] =
    new RankSplitCore.Prefix(keys, values, count)

  /**
   * One dense prefix. Ties are still input order because the ids are ascending and [[RadixPass]]
   * is stable. The source batch is not reused: it still holds dropped rows. The copy is what
   * [[RadixPass]] ping-pongs, so this does not allocate the scratch.
   */
  private[columnar] inline def copyPrefixBody(
      selected: Selected,
  ): RankSplitCore.Prefix[K] =
    val count = selected.count
    if (count == 0) then emptyPrefix
    else
      val (keys, values) = checkedPair(selected.batch)
      val keyValues = arrayOf(keys)
      val valueValues = arrayOf(values)
      val copiedKeys = newArray(count)
      val copiedValues = newArray(count)
      var slot = 0
      while (slot < count) {
        val row = selected.rows(slot)
        copiedKeys(slot) = keyValues(row)
        copiedValues(slot) = valueValues(row)
        slot += 1
      }
      newPrefix(copiedKeys, copiedValues, count)

  /** Sort one copied prefix. `count <= 1` publishes the copy and does not allocate scratch. */
  private[columnar] inline def radixPrefixBody(
      prefix: RankSplitCore.Prefix[K],
  ): ColumnBatch =
    val count = prefix.count
    if (count == 0) then emptyPairs
    else if (count == 1) then present(prefix.keys, prefix.values, count)
    else radix(prefix.keys, prefix.values, count)

  private[columnar] inline def present(
      keys: Array[K],
      values: Array[K],
      rows: Int,
  ): ColumnBatch =
    pairs(keys, Validity.allValid(rows).words, values, Validity.allValid(rows).words, rows)

  private[columnar] inline def sortBatchBody(
      batch: ColumnBatch,
  ): ColumnBatch =
    val (keys, values) = checkedPair(batch)
    val rows = batch.length
    if (rows <= 1) then batch
    else
      val order = new Array[Int](rows)
      var row = 0
      while (row < rows) {
        order(row) = row
        row += 1
      }
      sortIndices(arrayOf(keys), validityOf(keys).words, order)
      gather(keys, values, order)

  /**
   * One dense run of the live prefix. `order` holds the absolute ids, so the index sort and
   * `gather` are the ones `sortBatch` uses. Ties keep the smaller id, which is input order. A null
   * key orders as zero and stays null. The batch has `count` rows, including when `count` is 0 or
   * 1: the source still holds the dropped rows, so it is not reused.
   */
  private[columnar] inline def sortSelectedBody(
      selected: Selected,
  ): ColumnBatch =
    val (keys, values) = checkedPair(selected.batch)
    val count = selected.count
    val order = new Array[Int](count)
    var slot = 0
    while (slot < count) {
      order(slot) = selected.rows(slot)
      slot += 1
    }
    sortIndices(arrayOf(keys), validityOf(keys).words, order)
    gather(keys, values, order)

  private[columnar] inline def effective(
      keys: Array[K],
      keyWords: Array[Long],
      row: Int,
  ): K =
    if (Validity.isSet(keyWords, row)) keys(row) else zero

  private[columnar] inline def gatherBody(
      keys: Col,
      values: Col,
      order: Array[Int],
  ): ColumnBatch =
    val count = order.length
    val outKeys = newArray(count)
    val outValues = newArray(count)
    val keyWords = Validity.allocate(count)
    val valueWords = Validity.allocate(count)
    val srcKeys = arrayOf(keys)
    val srcValues = arrayOf(values)
    val srcKeyWords = validityOf(keys).words
    val srcValueWords = validityOf(values).words
    var out = 0
    while (out < count) {
      val row = order(out)
      if (Validity.isSet(srcKeyWords, row)) then
        outKeys(out) = srcKeys(row)
        Validity.setBit(keyWords, out)
      if (Validity.isSet(srcValueWords, row)) then
        outValues(out) = srcValues(row)
        Validity.setBit(valueWords, out)
      out += 1
    }
    pairs(outKeys, keyWords, outValues, valueWords, count)

  /**
   * Merge of present runs. Equal keys keep the earlier run. One run is sliced. Two runs are a
   * direct merge. More runs use the kind's run heap.
   */
  final def mergeDense(
      runs: Vector[ColumnBatch],
      rows: Int,
      partitions: Int,
  ): Vector[ColumnBatch] =
    val opened: Array[RankSplitCore.Run[K]] = openRuns(runs)
    var live = 0
    var run = 0
    while (run < opened.length) {
      if (opened(run).length > 0) then live += 1
      run += 1
    }
    countMerge(live)
    require(live > 0, s"dense rank split lost $rows rows")
    if (live == 1 && partitions == 1) then onePartition(runs)
    else if (live == 1) then sliceOne(opened, rows, partitions)
    else if (live == 2) then mergeTwo(opened, rows, partitions)
    else mergeHeap(opened, rows, partitions)

  final def onePartition(runs: Vector[ColumnBatch]): Vector[ColumnBatch] =
    runs.iterator.find(_.length > 0) match
      case Some(batch) => Vector(batch)
      case None =>
        throw new IllegalStateException("dense rank split lost its only run")

  private[columnar] inline def sliceOneBody(
      opened: Array[RankSplitCore.Run[K]],
      rows: Int,
      partitions: Int,
  ): Vector[ColumnBatch] =
    var chosen = 0
    var run = 0
    while (run < opened.length) {
      if (opened(run).length > 0) then chosen = run
      run += 1
    }
    val source = opened(chosen)
    val sizes = RankBounds.outputSizes(rows, partitions)
    val out = new Array[ColumnBatch](partitions)
    var part = 0
    while (part < partitions) {
      val size = sizes(part)
      if (size == 0) then out(part) = emptyPairs
      else
        val start = RankBounds.firstRank(part, rows, partitions)
        val keys = newArray(size)
        val values = newArray(size)
        System.arraycopy(source.keys, start, keys, 0, size)
        System.arraycopy(source.values, start, values, 0, size)
        out(part) = present(keys, values, size)
      part += 1
    }
    out.toVector

  private[columnar] inline def mergeTwoBody(
      opened: Array[RankSplitCore.Run[K]],
      rows: Int,
      partitions: Int,
  ): Vector[ColumnBatch] =
    var first = -1
    var second = -1
    var run = 0
    while (run < opened.length) {
      if (opened(run).length > 0) then
        if (first < 0) then first = run
        else second = run
      run += 1
    }
    val left = opened(first)
    val right = opened(second)
    val leftKeys = left.keys
    val leftValues = left.values
    val rightKeys = right.keys
    val rightValues = right.values
    val leftRows = left.length
    val rightRows = right.length
    var leftAt = 0
    var rightAt = 0
    val sizes = RankBounds.outputSizes(rows, partitions)
    val out = new Array[ColumnBatch](partitions)
    var part = 0
    while (part < partitions) {
      val size = sizes(part)
      if (size == 0) then out(part) = emptyPairs
      else
        val keys = newArray(size)
        val values = newArray(size)
        var filled = 0
        while (filled < size) {
          val takeLeft =
            rightAt == rightRows ||
              (leftAt < leftRows && lessEq(leftKeys(leftAt), rightKeys(rightAt)))
          if (takeLeft) then
            keys(filled) = leftKeys(leftAt)
            values(filled) = leftValues(leftAt)
            leftAt += 1
          else
            keys(filled) = rightKeys(rightAt)
            values(filled) = rightValues(rightAt)
            rightAt += 1
          filled += 1
        }
        out(part) = present(keys, values, size)
      part += 1
    }
    require(leftAt + rightAt == rows, s"dense merge wrote ${leftAt + rightAt} of $rows")
    out.toVector

  private[columnar] inline def mergeHeapBody(
      opened: Array[RankSplitCore.Run[K]],
      rows: Int,
      partitions: Int,
  ): Vector[ColumnBatch] =
    val cursors = new Array[Int](opened.length)
    val heapKeys = newArray(opened.length)
    val heap = newHeap(heapKeys)
    var run = 0
    while (run < opened.length) {
      if (opened(run).length > 0) then
        heapKeys(run) = opened(run).keys(0)
        push(heap, run)
      run += 1
    }
    val sizes = RankBounds.outputSizes(rows, partitions)
    val out = new Array[ColumnBatch](partitions)
    var part = 0
    var written = 0
    while (part < partitions) {
      val size = sizes(part)
      if (size == 0) then out(part) = emptyPairs
      else
        val keys = newArray(size)
        val values = newArray(size)
        var filled = 0
        while (filled < size) {
          val chosen = pop(heap)
          val cursor = cursors(chosen)
          val source = opened(chosen)
          keys(filled) = source.keys(cursor)
          values(filled) = source.values(cursor)
          val next = cursor + 1
          cursors(chosen) = next
          if (next < source.length) then
            heapKeys(chosen) = source.keys(next)
            push(heap, chosen)
          filled += 1
        }
        written += size
        out(part) = present(keys, values, size)
      part += 1
    }
    require(written == rows, s"dense heap merge wrote $written of $rows")
    out.toVector

  private[columnar] inline def mergeBody(
      runs: Vector[ColumnBatch],
      rows: Int,
      partitions: Int,
  ): Vector[ColumnBatch] =
    val opened = openRuns(runs)
    val cursors = new Array[Int](opened.length)
    val keys = newArray(opened.length)
    val heap = newHeap(keys)
    var run = 0
    var live = 0
    while (run < opened.length) {
      if (opened(run).length > 0) then
        pushRun(heap, keys, opened, cursors, run)
        live += 1
      run += 1
    }
    countMerge(live)
    scatter(rows, partitions, () => !isEmpty(heap)) { sink =>
      val chosen = pop(heap)
      val cursor = cursors(chosen)
      val source = opened(chosen)
      val keyOn = Validity.isSet(source.keyWords, cursor)
      val valueOn = Validity.isSet(source.valueWords, cursor)
      write(
        sink,
        keyOn,
        if (keyOn) source.keys(cursor) else zero,
        valueOn,
        if (valueOn) source.values(cursor) else zero,
      )
      cursors(chosen) = cursor + 1
      if (cursors(chosen) < source.length) then pushRun(heap, keys, opened, cursors, chosen)
    }

  /**
   * Snapshot the effective key, then push. The heap reads `keys(id)` and does not recompute it.
   */
  private[columnar] inline def pushRunBody(
      heap: Heap,
      keys: Array[K],
      opened: Array[RankSplitCore.Run[K]],
      cursors: Array[Int],
      id: Int,
  ): Unit =
    val source = opened(id)
    keys(id) = effective(source.keys, source.keyWords, cursors(id))
    push(heap, id)

  final def openRuns(
      runs: Vector[ColumnBatch],
  ): Array[RankSplitCore.Run[K]] =
    val opened = new Array[RankSplitCore.Run[K]](runs.length)
    val batches = runs.iterator
    var at = 0
    while (batches.hasNext) {
      val batch = batches.next()
      val (keys, values) = checkedPair(batch)
      opened(at) = new RankSplitCore.Run(
        arrayOf(keys),
        validityOf(keys).words,
        arrayOf(values),
        validityOf(values).words,
        batch.length,
      )
      at += 1
    }
    opened

  final def checkedPair(
      batch: ColumnBatch,
  ): (Col, Col) =
    require(
      batch.columns.length == 2,
      s"sortAndSplit expected two ${typeName} columns, got ${batch.schema.mkString("[", ", ", "]")}",
    )
    val keys = columnAt(batch, 0)
    val values = columnAt(batch, 1)
    require(
      lengthOf(keys) == batch.length && lengthOf(values) == batch.length,
      s"key length ${lengthOf(keys)}, value length ${lengthOf(values)}, and batch length ${batch.length} disagree",
    )
    (keys, values)

/** Run and prefix holders for the rank-split bodies in the class above. */
private[scarlet] object RankSplitCore:

  /** Gathered dense prefix. [[RadixPass]] uses `keys` and `values` as ping-pong storage. */
  final class Prefix[K](val keys: Array[K], val values: Array[K], val count: Int)

  /** Live prefix copied off the source selections. No field points at a [[Selected]]. */
  sealed trait SelectedRun[K]

  final class EmptyRun[K] extends SelectedRun[K]

  final class DenseRun[K](
      val prefixes: Vector[Prefix[K]],
      val rows: Int,
      val parallelism: Int,
  ) extends SelectedRun[K]

  final class SparseRun[K](val runs: Vector[ColumnBatch], val rows: Int) extends SelectedRun[K]

  final class Run[K](
      val keys: Array[K],
      val keyWords: Array[Long],
      val values: Array[K],
      val valueWords: Array[Long],
      val length: Int,
  )
