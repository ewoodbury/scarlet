package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.internal.*

@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object WideWindowRatios:

  /** `percent_rank` and `cume_dist` columns, aligned with `calls`. */
  def ratiosOf(
      batch: ColumnBatch,
      bounds: WideWindowBounds,
      calls: Vector[WindowCall],
  ): Vector[Option[Column]] =
    if !calls.exists(call => call.fn == WindowFn.PercentRank || call.fn == WindowFn.CumeDist) then
      Vector.fill(calls.size)(None)
    else
      val percents = new Array[Double](batch.length)
      val cumes = new Array[Double](batch.length)
      var row = 0
      while row < batch.length do
        val start = row
        var end = row + 1
        while end < batch.length && !bounds.opens(end) do end += 1
        val size = end - start
        var peer = start
        while peer < end do
          var peerEnd = peer + 1
          while peerEnd < end && !bounds.turns(peerEnd) do peerEnd += 1
          val percent = if size <= 1 then 0.0 else (peer - start).toDouble / (size - 1).toDouble
          val cume = (peerEnd - start).toDouble / size.toDouble
          var at = peer
          while at < peerEnd do
            percents(at) = percent
            cumes(at) = cume
            at += 1
          peer = peerEnd
        row = end
      val percentColumn =
        Float64Column.of(percents, Validity.allValid(batch.length), batch.length)
      val cumeColumn = Float64Column.of(cumes, Validity.allValid(batch.length), batch.length)
      calls.map {
        case WindowCall(WindowFn.PercentRank, _) => Some(percentColumn)
        case WindowCall(WindowFn.CumeDist, _) => Some(cumeColumn)
        case _ => None
      }
