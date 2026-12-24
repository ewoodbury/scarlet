package com.ewoodbury.scarlet.columnar.internal

import java.util.Arrays

/**
 * Rank-split of long-pair partitions: the long kind of [[RankSplitCore]], which holds the order,
 * the merge, the empty-input rules, and the retention notes. A null key or a null value keeps the
 * bottom-up merge of row indexes below; a dense run uses [[RadixPass]]. The run heap is
 * [[OrderedRunHeapLong]]. This object does not choose spill. [[RankSplitLongRuns]] does, and it
 * calls this split when the input fits.
 */
private[scarlet] object RankSplitLong extends RankSplitCore[Long]:

  def countMerge(live: Int): Unit = ()

  type Col = Int64Column
  type Heap = OrderedRunHeapLong
  type Sink = RankScatterLong.Sink

  def emptyPairs: ColumnBatch = ColumnBatches.emptyLongPairs
  val emptyPrefix: RankSplitCore.Prefix[Long] =
    new RankSplitCore.Prefix(new Array[Long](0), new Array[Long](0), 0)
  inline def zero: Long = 0L
  inline def lessEq(left: Long, right: Long): Boolean = left <= right
  inline def newArray(size: Int): Array[Long] = new Array[Long](size)
  inline def copyOf(source: Array[Long], size: Int): Array[Long] =
    Arrays.copyOf(source, size)
  def columnAt(batch: ColumnBatch, ordinal: Int): Int64Column =
    ColumnHash.int64At(batch, ordinal)
  inline def arrayOf(column: Int64Column): Array[Long] = column.values
  inline def validityOf(column: Int64Column): Validity = column.validity
  inline def lengthOf(column: Int64Column): Int = column.length
  def typeName: String = "Int64"
  inline def newHeap(keys: Array[Long]): OrderedRunHeapLong = new OrderedRunHeapLong(keys)
  inline def push(heap: OrderedRunHeapLong, id: Int): Unit = heap.push(id)
  inline def pop(heap: OrderedRunHeapLong): Int = heap.pop()
  inline def isEmpty(heap: OrderedRunHeapLong): Boolean = heap.isEmpty

  def radix(keys: Array[Long], values: Array[Long], rows: Int): ColumnBatch =
    val sorted = RadixPass.sortLongs(keys, values, rows)
    present(sorted.keys, sorted.values, rows)

  def pairs(
      keys: Array[Long],
      keyWords: Array[Long],
      values: Array[Long],
      valueWords: Array[Long],
      rows: Int,
  ): ColumnBatch = RankScatterLong.pairs(keys, keyWords, values, valueWords, rows)

  def scatter(rows: Int, partitions: Int, ready: () => Boolean)(
      write: Sink => Unit,
  ): Vector[ColumnBatch] = RankScatterLong.scatter(rows, partitions, ready)(write)

  inline def write(
      sink: Sink,
      keyPresent: Boolean,
      key: Long,
      valuePresent: Boolean,
      value: Long,
  ): Unit = sink.write(keyPresent, key, valuePresent, value)

  def sortBatch(batch: ColumnBatch): ColumnBatch = sortBatchBody(batch)
  def sortSelected(selected: Selected): ColumnBatch = sortSelectedBody(selected)
  def sortBatchDense(batch: ColumnBatch): ColumnBatch = sortBatchDenseBody(batch)
  def copyPrefix(selected: Selected): RankSplitCore.Prefix[Long] =
    copyPrefixBody(selected)
  def radixPrefix(prefix: RankSplitCore.Prefix[Long]): ColumnBatch =
    radixPrefixBody(prefix)
  def rowsPresent(keys: Int64Column, values: Int64Column, ids: Array[Int], count: Int): Boolean =
    rowsPresentBody(keys, values, ids, count)
  def gather(keys: Int64Column, values: Int64Column, order: Array[Int]): ColumnBatch =
    gatherBody(keys, values, order)
  def sliceOne(
      opened: Array[RankSplitCore.Run[Long]],
      rows: Int,
      partitions: Int,
  ): Vector[ColumnBatch] =
    sliceOneBody(opened, rows, partitions)
  def mergeTwo(
      opened: Array[RankSplitCore.Run[Long]],
      rows: Int,
      partitions: Int,
  ): Vector[ColumnBatch] =
    mergeTwoBody(opened, rows, partitions)
  def mergeHeap(
      opened: Array[RankSplitCore.Run[Long]],
      rows: Int,
      partitions: Int,
  ): Vector[ColumnBatch] =
    mergeHeapBody(opened, rows, partitions)
  def pushRun(
      heap: Heap,
      keys: Array[Long],
      opened: Array[RankSplitCore.Run[Long]],
      cursors: Array[Int],
      id: Int,
  ): Unit = pushRunBody(heap, keys, opened, cursors, id)
  def merge(runs: Vector[ColumnBatch], rows: Int, partitions: Int): Vector[ColumnBatch] =
    mergeBody(runs, rows, partitions)

  /** Sort `order` by effective key, then by the row index stored in `order`. */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  def sortIndices(keys: Array[Long], keyWords: Array[Long], order: Array[Int]): Unit =
    IndexMerge.sort(order) { (src, dst, start, mid, end) =>
      mergeIndices(keys, keyWords, src, dst, start, mid, end)
    }

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def mergeIndices(
      keys: Array[Long],
      keyWords: Array[Long],
      src: Array[Int],
      dst: Array[Int],
      start: Int,
      mid: Int,
      end: Int,
  ): Unit =
    var left = start
    var right = mid
    var out = start
    while (left < mid && right < end) {
      if (before(keys, keyWords, src(left), src(right))) then
        dst(out) = src(left)
        left += 1
      else
        dst(out) = src(right)
        right += 1
      out += 1
    }
    while (left < mid) {
      dst(out) = src(left)
      left += 1
      out += 1
    }
    while (right < end) {
      dst(out) = src(right)
      right += 1
      out += 1
    }

  /** Earlier effective key first. Equal keys keep the smaller input row index. */
  private def before(
      keys: Array[Long],
      keyWords: Array[Long],
      leftRow: Int,
      rightRow: Int,
  ): Boolean =
    val order = java.lang.Long.compare(
      longKey(keys, keyWords, leftRow),
      longKey(keys, keyWords, rightRow),
    )
    order < 0 || (order == 0 && leftRow < rightRow)

  private def longKey(keys: Array[Long], keyWords: Array[Long], row: Int): Long =
    if (Validity.isSet(keyWords, row)) keys(row) else 0L
