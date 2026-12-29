package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.NarrowPipeline.AffineSource

/**
 * A sum of `source + delta`, or `delta - source` when `negate`, with the computed value wrapped as
 * an int when `int32Result`.
 */
private[execution] final case class Affine(
    source: Int,
    delta: Long,
    int32Result: Boolean,
    negate: Boolean,
)

/**
 * Many affine sums of one source from one pass over it.
 *
 * Long sums wrap, so over `n` present rows `sum(source + delta)` is `sum(source) + n * delta` bit
 * for bit. A result wrapped as an int per row follows that only when no row of the chunk wraps,
 * which the chunk's least and greatest values decide.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.Null"))
private[execution] object AffineSums:

  /** Adds the `n` selected rows of `view` to `sums` and `seen` at each of `measures`. */
  def add(
      view: AffineSource,
      dense: Boolean,
      sel: Array[Int],
      n: Int,
      affines: Array[Affine],
      measures: Array[Int],
      sums: Array[Long],
      seen: Array[Boolean],
  ): Unit =
    val (ints, longs, present, off) = (view.ints, view.longs, view.pres, view.off)
    var total = 0L
    var count = 0
    var low = Int.MaxValue
    var high = Int.MinValue
    var i = 0
    if ints != null && dense && present == null then
      count = n
      while i < n do
        total += ints(off + i).toLong
        i += 1
      i = 0
      while i < n do
        low = math.min(low, ints(off + i))
        high = math.max(high, ints(off + i))
        i += 1
    else
      while i < n do
        val row = if dense then i else sel(i)
        if present == null || present(row) then
          count += 1
          if ints == null then total += longs(off + row)
          else
            val value = ints(off + row)
            total += value.toLong
            low = math.min(low, value)
            high = math.max(high, value)
        i += 1
    if count > 0 then
      var at = 0
      while at < measures.length do
        val measure = measures(at)
        val affine = affines(measure)
        val delta = affine.delta
        sums(measure) += (
          if wraps(affine, ints != null, low, high) then wrapped(view, dense, sel, n, affine)
          else if affine.negate then count * delta - total
          else count * delta + total
        )
        seen(measure) = true
        at += 1

  private def wraps(affine: Affine, narrow: Boolean, low: Int, high: Int): Boolean =
    narrow && affine.int32Result && {
      val delta = affine.delta.toInt.toLong
      val (first, last) =
        if affine.negate then (delta - high, delta - low) else (low + delta, high + delta)
      affine.delta != delta || first < Int.MinValue || last > Int.MaxValue
    }

  private def wrapped(
      view: AffineSource,
      dense: Boolean,
      sel: Array[Int],
      n: Int,
      affine: Affine,
  ): Long =
    val delta = affine.delta.toInt
    var total = 0L
    var i = 0
    while i < n do
      val row = if dense then i else sel(i)
      if view.pres == null || view.pres(row) then
        val value = view.ints(view.off + row)
        total += (if affine.negate then delta - value else value + delta).toLong
      i += 1
    total
