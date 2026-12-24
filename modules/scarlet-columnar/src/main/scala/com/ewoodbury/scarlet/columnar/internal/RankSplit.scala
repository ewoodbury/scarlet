package com.ewoodbury.scarlet.columnar.internal

import java.util.Arrays
import java.util.concurrent.atomic.AtomicInteger

/**
 * Rank-split of int-pair partitions: the int kind of [[RankSplitCore]], which holds the order, the
 * merge, the empty-input rules, and the retention notes. A null key or a null value keeps
 * [[IntIndexSort]]; a dense run uses [[RadixPass]]. The run heap is [[OrderedRunHeap]].
 */
private[scarlet] object RankSplit extends RankSplitCore[Int]:

  private val runsForTestCounter = new AtomicInteger(0)
  private val mergesForTestCounter = new AtomicInteger(0)

  /** Non-empty runs in the most recent merge (the final one of a halved sort). */
  private[scarlet] def runsForTest: Int = runsForTestCounter.get

  /** In-memory merges since [[resetForTest]]. A halved sort counts three. */
  private[scarlet] def mergePassesForTest: Int = mergesForTestCounter.get

  /** Clears the run and merge counters. */
  private[scarlet] def resetForTest(): Unit =
    runsForTestCounter.set(0)
    mergesForTestCounter.set(0)

  def countMerge(live: Int): Unit =
    runsForTestCounter.set(live)
    val _ = mergesForTestCounter.incrementAndGet()

  type Col = Int32Column
  type Heap = OrderedRunHeap
  type Sink = RankScatter.Sink

  def emptyPairs: ColumnBatch = ColumnBatches.emptyIntPairs
  val emptyPrefix: RankSplitCore.Prefix[Int] =
    new RankSplitCore.Prefix(new Array[Int](0), new Array[Int](0), 0)
  inline def zero: Int = 0
  inline def lessEq(left: Int, right: Int): Boolean = left <= right
  inline def newArray(size: Int): Array[Int] = new Array[Int](size)
  inline def copyOf(source: Array[Int], size: Int): Array[Int] =
    Arrays.copyOf(source, size)
  def columnAt(batch: ColumnBatch, ordinal: Int): Int32Column =
    ColumnHash.int32At(batch, ordinal)
  inline def arrayOf(column: Int32Column): Array[Int] = column.values
  inline def validityOf(column: Int32Column): Validity = column.validity
  inline def lengthOf(column: Int32Column): Int = column.length
  def typeName: String = "Int32"
  inline def newHeap(keys: Array[Int]): OrderedRunHeap = new OrderedRunHeap(keys)
  inline def push(heap: OrderedRunHeap, id: Int): Unit = heap.push(id)
  inline def pop(heap: OrderedRunHeap): Int = heap.pop()
  inline def isEmpty(heap: OrderedRunHeap): Boolean = heap.isEmpty

  def radix(keys: Array[Int], values: Array[Int], rows: Int): ColumnBatch =
    val sorted = RadixPass.sortInts(keys, values, rows)
    present(sorted.keys, sorted.values, rows)

  def pairs(
      keys: Array[Int],
      keyWords: Array[Long],
      values: Array[Int],
      valueWords: Array[Long],
      rows: Int,
  ): ColumnBatch = RankScatter.pairs(keys, keyWords, values, valueWords, rows)

  def scatter(rows: Int, partitions: Int, ready: () => Boolean)(
      write: Sink => Unit,
  ): Vector[ColumnBatch] = RankScatter.scatter(rows, partitions, ready)(write)

  inline def write(
      sink: Sink,
      keyPresent: Boolean,
      key: Int,
      valuePresent: Boolean,
      value: Int,
  ): Unit = sink.write(keyPresent, key, valuePresent, value)

  def sortBatch(batch: ColumnBatch): ColumnBatch = sortBatchBody(batch)
  def sortSelected(selected: Selected): ColumnBatch = sortSelectedBody(selected)
  def sortBatchDense(batch: ColumnBatch): ColumnBatch = sortBatchDenseBody(batch)
  def copyPrefix(selected: Selected): RankSplitCore.Prefix[Int] =
    copyPrefixBody(selected)
  def radixPrefix(prefix: RankSplitCore.Prefix[Int]): ColumnBatch =
    radixPrefixBody(prefix)
  def rowsPresent(keys: Int32Column, values: Int32Column, ids: Array[Int], count: Int): Boolean =
    rowsPresentBody(keys, values, ids, count)
  def gather(keys: Int32Column, values: Int32Column, order: Array[Int]): ColumnBatch =
    gatherBody(keys, values, order)
  def sliceOne(
      opened: Array[RankSplitCore.Run[Int]],
      rows: Int,
      partitions: Int,
  ): Vector[ColumnBatch] =
    sliceOneBody(opened, rows, partitions)
  def mergeTwo(
      opened: Array[RankSplitCore.Run[Int]],
      rows: Int,
      partitions: Int,
  ): Vector[ColumnBatch] =
    mergeTwoBody(opened, rows, partitions)
  def mergeHeap(
      opened: Array[RankSplitCore.Run[Int]],
      rows: Int,
      partitions: Int,
  ): Vector[ColumnBatch] =
    mergeHeapBody(opened, rows, partitions)
  def pushRun(
      heap: Heap,
      keys: Array[Int],
      opened: Array[RankSplitCore.Run[Int]],
      cursors: Array[Int],
      id: Int,
  ): Unit = pushRunBody(heap, keys, opened, cursors, id)
  def merge(runs: Vector[ColumnBatch], rows: Int, partitions: Int): Vector[ColumnBatch] =
    mergeBody(runs, rows, partitions)

  /** Sort `order` by effective key. Equal keys keep the smaller input row index. */
  def sortIndices(keys: Array[Int], keyWords: Array[Long], order: Array[Int]): Unit =
    if (order.length > 1) then IntIndexSort.sort(keys, keyWords, order)
