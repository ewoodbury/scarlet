package com.ewoodbury.scarlet.columnar.internal

import java.util.Arrays

/**
 * Stable sort of row indexes by effective int key.
 *
 * A null key orders as zero. The sort key is that effective key with the sign bit flipped, so an
 * unsigned radix matches `Integer.compare`. Least-significant digit order is stable, and the index
 * array starts in input order, so equal keys keep the smaller row index.
 *
 * Two 16-bit passes read and write the index and the packed key sequentially. The bottom-up merge
 * this replaces reread the key array through a permuted index on every pass, and the pass count
 * grew with the run. Each of those passes also clears and scans 65,536 buckets, however few the
 * rows are, so fewer rows take four 8-bit passes, and a handful is inserted in place.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[columnar] object IntIndexSort:

  /** Up to this many rows, inserting them in order beats any pass over buckets. */
  private[columnar] val InsertRows = 48

  /** From this many rows on, two wide passes cost less than four narrow ones. */
  private[columnar] val WideRows = 1 << 15

  /** `1 << 31`, not the hex literal: that literal is a `Long` and would not flip an `Int`. */
  private val SignBit = 1 << 31

  def sort(keys: Array[Int], keyWords: Array[Long], order: Array[Int]): Unit =
    val rows = order.length
    if (rows > 1) then
      val packed = new Array[Int](rows)
      val present = Validity.livePresent(keyWords, keys.length)
      var index = 0
      while (index < rows) {
        val row = order(index)
        val key = if (present || Validity.isSet(keyWords, row)) keys(row) else 0
        packed(index) = key ^ SignBit
        index += 1
      }
      if rows <= InsertRows then insert(packed, order)
      else
        val bufOrder = new Array[Int](rows)
        val bufKey = new Array[Int](rows)
        val bits = if rows < WideRows then 8 else 16
        val counts = new Array[Int](1 << bits)
        var shift = 0
        while shift < 32 do
          pass(packed, order, bufKey, bufOrder, rows, shift, counts)
          pass(bufKey, bufOrder, packed, order, rows, shift + bits, counts)
          shift += 2 * bits

  /**
   * Orders the rows as the passes do: the key as an unsigned int, and equal keys stay in place.
   */
  private def insert(packed: Array[Int], order: Array[Int]): Unit =
    var next = 1
    while next < packed.length do
      val key = packed(next)
      val row = order(next)
      val rank = key ^ SignBit
      var at = next
      while at > 0 && (packed(at - 1) ^ SignBit) > rank do
        packed(at) = packed(at - 1)
        order(at) = order(at - 1)
        at -= 1
      packed(at) = key
      order(at) = row
      next += 1

  private def pass(
      srcKey: Array[Int],
      srcOrder: Array[Int],
      dstKey: Array[Int],
      dstOrder: Array[Int],
      rows: Int,
      shift: Int,
      counts: Array[Int],
  ): Unit =
    val buckets = counts.length
    val mask = buckets - 1
    Arrays.fill(counts, 0)
    var index = 0
    while (index < rows) {
      val bucket = (srcKey(index) >>> shift) & mask
      counts(bucket) += 1
      index += 1
    }
    var sum = 0
    var bucket = 0
    while (bucket < buckets) {
      val count = counts(bucket)
      counts(bucket) = sum
      sum += count
      bucket += 1
    }
    index = 0
    while (index < rows) {
      val bucket = (srcKey(index) >>> shift) & mask
      val slot = counts(bucket)
      counts(bucket) = slot + 1
      dstKey(slot) = srcKey(index)
      dstOrder(slot) = srcOrder(index)
      index += 1
    }
