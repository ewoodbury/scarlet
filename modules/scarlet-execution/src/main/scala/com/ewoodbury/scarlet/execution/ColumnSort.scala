package com.ewoodbury.scarlet.execution

import java.util.concurrent.atomic.AtomicInteger

import com.ewoodbury.scarlet.columnar.internal.WideOrder
import com.ewoodbury.scarlet.core.internal.{Partition, SortKey}

/**
 * Sorts already-encoded column batches with the existing [[WideOrder]] kernel and [[SortSpill]],
 * then emits one partition.
 *
 * The user-visible partition count stays one; this does not change that parity pin. Because the
 * result is one partition, a range shuffle and a per-range sort would only copy the same rows
 * again. This path therefore sorts the input batches once. A null key still orders after every
 * present value.
 */
private[execution] object ColumnSort:

  /**
   * Kept rows at or under a quarter of the input use the bounded heap. A larger `k + offset`, or a
   * count that already covers every row, stays on the full sort. A wide row uses the heap whenever
   * the limit is smaller than the input, because sorting copies every payload column.
   */
  private val HeapRowsPerKept = 4L

  /** Payload columns at which a full sort copies more than a small top-N heap. */
  private val WideColumns = 8

  private val heapRuns = new AtomicInteger(0)

  /** How many times [[top]] selected with the bounded heap since the last reset. */
  private[execution] def heapRunsForTest: Int = heapRuns.get

  private[execution] def resetHeapRunsForTest(): Unit =
    val _ = heapRuns.set(0)

  def run(
      parts: Seq[Partition[?]],
      keys: Vector[SortKey],
      query: QueryContext,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] = run(parts, keys, Int.MaxValue, query)

  /** All rows in order, or when they had to be spilled only the first `limit`. */
  private def run(
      parts: Seq[Partition[?]],
      keys: Vector[SortKey],
      limit: Int,
      query: QueryContext,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    val fields = ColumnSlices.fields(parts, "wide sort child has no schema")
    val input = ColumnSlices.batchesOrEmpty(parts, fields).toVector
    val workers = math.max(query.conf.threadPoolSize, 1)
    val sorted = SortSpill.sort(input, keys, limit, query) {
      if limit == Int.MaxValue then WideOrder.sort(input, keys, workers)
      else WideOrder.top(input, keys, limit, workers)
    }
    Seq(Partition(sorted.map(WideColumnExchange.ColumnSlice(fields, _))))

  /**
   * The first `count` rows of [[run]]. The kept rows are small, so only the key columns are
   * reserved. When `count` covers every row, a narrow input keeps more than a quarter of its rows,
   * or even the keys would spill, this is [[run]], so the full sort keeps its spill. A wide input
   * uses the heap for any smaller limit.
   */
  def top(
      parts: Seq[Partition[?]],
      keys: Vector[SortKey],
      count: Int,
      query: QueryContext,
  ): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    val fields = ColumnSlices.fields(parts, "wide sort child has no schema")
    val input = ColumnSlices.batchesOrEmpty(parts, fields)
    val rows = input.iterator.map(_.length.toLong).sum
    val estimate = rows * 9L * keys.size
    val fits = count >= 0 && rows > count.toLong
    val narrowHeap = count.toLong * HeapRowsPerKept <= rows
    val small = fits && (narrowHeap || fields.size >= WideColumns)
    if !small || query.memory.shouldSpill(estimate) then
      run(parts, keys, if count > 0 then count else Int.MaxValue, query)
    else
      val _ = heapRuns.incrementAndGet()
      val workers = math.max(query.conf.threadPoolSize, 1)
      val batch = query.memory.withReservation(estimate) {
        WideOrder.top(input, keys, count, workers)
      }
      ColumnSlices.one(fields, batch)
