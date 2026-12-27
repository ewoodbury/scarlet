package com.ewoodbury.scarlet.columnar.internal

import java.util.Arrays

/**
 * The skeleton shared by the in-memory pair sorts ([[IntLongSort]], [[ValueSort]]): validate the
 * shape, check every batch even when the input is empty, sort one ref per row, then cut the
 * sorted refs at the [[RankBounds]] partition boundaries. The caller supplies the batch check,
 * the ref builder, the ordering, and the per-partition gather.
 */
private[scarlet] object PairSortSupport:

  /** Input order: earlier batch first, then earlier row. The tie-break of every pair sort. */
  def inputOrder(leftBatch: Int, leftRow: Int, rightBatch: Int, rightRow: Int): Int =
    val byBatch = java.lang.Integer.compare(leftBatch, rightBatch)
    if (byBatch != 0) then byBatch else java.lang.Integer.compare(leftRow, rightRow)

  def sortedPairs[A <: AnyRef](
      batches: Vector[ColumnBatch],
      partitions: Int,
      message: String,
      empty: ColumnBatch,
      check: ColumnBatch => Unit,
      buildOrder: (Vector[ColumnBatch], Int) => Array[A],
      compare: java.util.Comparator[A],
      gather: (Vector[ColumnBatch], Array[A], Int, Int) => ColumnBatch,
  ): Vector[ColumnBatch] =
    require(partitions > 0, s"numPartitions must be positive, got $partitions")
    require(batches.nonEmpty, message)
    val rows = batches.foldLeft(0)((total, batch) => total + batch.length)
    if (rows == 0) then
      batches.foreach(check)
      Vector.fill(partitions)(empty)
    else
      val order = buildOrder(batches, rows)
      Arrays.sort(order, compare)
      val sizes = RankBounds.outputSizes(rows, partitions)
      Vector.tabulate(partitions) { part =>
        val size = sizes(part)
        if (size == 0) then empty
        else gather(batches, order, RankBounds.firstRank(part, rows, partitions), size)
      }
