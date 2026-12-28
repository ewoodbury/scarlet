package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.internal.*

@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object WideWindowRatios:

  /** `percent_rank` and `cume_dist` columns, aligned with `calls`. */
  def ratiosOf(
      batch: ColumnBatch,
      partitions: Vector[Int],
      keys: Vector[SortKey],
      calls: Vector[WindowCall],
      compareOrdinals: (ColumnBatch, Vector[Int], Int, Int) => Int,
      compareKeys: (ColumnBatch, Vector[SortKey], Int, Int) => Int,
  ): Vector[Option[Column]] =
    if !calls.exists(call => call.fn == WindowFn.PercentRank || call.fn == WindowFn.CumeDist) then
      Vector.fill(calls.size)(None)
    else
      val sizes = ratioPartitionSizes(batch, partitions, compareOrdinals)
      val percents = new Array[Double](batch.length)
      val cumes = new Array[Double](batch.length)
      var row = 0
      while row < batch.length do
        val start = row
        var peerStart = row
        while row < batch.length && compareOrdinals(batch, partitions, row, start) == 0 do
          if row > peerStart && compareKeys(batch, keys, row, row - 1) != 0 then
            fillCume(cumes, peerStart, row, start, sizes(start))
            peerStart = row
          if sizes(start) <= 1 then percents(row) = 0.0
          else percents(row) = (peerStart - start).toDouble / (sizes(start) - 1).toDouble
          row += 1
        fillCume(cumes, peerStart, row, start, sizes(start))
      val percentColumn =
        Float64Column.of(percents, Validity.allValid(batch.length), batch.length)
      val cumeColumn = Float64Column.of(cumes, Validity.allValid(batch.length), batch.length)
      calls.map {
        case WindowCall(WindowFn.PercentRank, _) => Some(percentColumn)
        case WindowCall(WindowFn.CumeDist, _) => Some(cumeColumn)
        case _ => None
      }

  /** Partition size for every row, filled in one pass over the sorted batch. */
  private def ratioPartitionSizes(
      batch: ColumnBatch,
      partitions: Vector[Int],
      compareOrdinals: (ColumnBatch, Vector[Int], Int, Int) => Int,
  ): Array[Int] =
    val sizes = new Array[Int](batch.length)
    var start = 0
    var row = 0
    while row < batch.length do
      if row > start && compareOrdinals(batch, partitions, row, start) != 0 then
        fillRatioSize(sizes, start, row)
        start = row
      row += 1
    fillRatioSize(sizes, start, batch.length)
    sizes

  private def fillRatioSize(sizes: Array[Int], start: Int, end: Int): Unit =
    var at = start
    while at < end do
      sizes(at) = end - start
      at += 1

  private def fillCume(
      cumes: Array[Double],
      peerStart: Int,
      end: Int,
      start: Int,
      size: Int,
  ): Unit =
    var at = peerStart
    while at < end do
      cumes(at) = (end - start).toDouble / size.toDouble
      at += 1
