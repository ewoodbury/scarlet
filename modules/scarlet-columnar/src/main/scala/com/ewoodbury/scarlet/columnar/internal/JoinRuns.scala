package com.ewoodbury.scarlet.columnar.internal

/**
 * Copies join-scatter rows into an output array. A run of consecutive source indexes is one block
 * copy. A gap is one store. Callers use this only when every listed row is present and the value
 * is copied unchanged.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[columnar] object JoinRuns:

  inline def copy[A](
      rows: Array[Int],
      count: Int,
      atStart: Int,
      values: Array[A],
      out: Array[A],
  ): Int =
    var index = 0
    var at = atStart
    while index < count do
      val row = rows(index)
      var end = index + 1
      while end < count && rows(end) == row + (end - index) do end += 1
      val run = end - index
      if run == 1 then out(at) = values(row)
      else System.arraycopy(values, row, out, at, run)
      at += run
      index = end
    at
