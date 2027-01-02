package com.ewoodbury.scarlet.parquet.internal

import com.ewoodbury.scarlet.core.internal.{HeapArrays, MemoryScope, Reservation}

/**
 * Page arrays one reader uses again. Filling a new array costs about as much as reading the page
 * into it, because the JVM clears it first. Holds no more arrays than pages were open at once.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[parquet] final class PageSpares:
  // Every array made here, handed out or not.
  private val reserved = new Reservation(MemoryScope.current)
  private var held = new Array[Array[Byte]](8)
  private var count = 0

  def give(page: Array[Byte]): Unit =
    if page.length > 0 then
      if count == held.length then held = java.util.Arrays.copyOf(held, count * 2)
      held(count) = page
      count += 1

  /** The smallest spare that holds `size` bytes, or a new array in place of the largest one. */
  def take(size: Int): Array[Byte] =
    var best = -1
    var largest = -1
    var i = 0
    while i < count do
      val length = held(i).length
      if length >= size && (best < 0 || length < held(best).length) then best = i
      if largest < 0 || length > held(largest).length then largest = i
      i += 1
    if best >= 0 then remove(best)
    else
      val gone = if largest >= 0 then HeapArrays.bytes(remove(largest).length, 1) else 0L
      // Pages of one column differ a little in size.
      val length = size + (size >> 3)
      reserved.add(HeapArrays.bytes(length, 1) - gone)
      new Array[Byte](length)

  /** Counts an array of `length` bytes that is not a page, in place of one of `before` bytes. */
  def count(length: Int, before: Int): Unit =
    reserved.add(HeapArrays.bytes(length, 1) - HeapArrays.bytes(before, 1))

  private val chunks = new Reservation(MemoryScope.current)

  /** Counts the arrays that hold one chunk of `columns` columns while it is decoded and copied. */
  def working(columns: Int): Unit =
    chunks.set(math.max(chunks.bytes, PageSpares.working(columns)))

  /** Gives back what is reserved. The reader takes no page after this. */
  def close(): Unit =
    chunks.close()
    reserved.close()

  private def remove(at: Int): Array[Byte] =
    val found = held(at)
    count -= 1
    held(at) = held(count)
    held(count) = Array.emptyByteArray
    found

private[parquet] object PageSpares:
  /** Values, codes, marks, levels and scratch of one decoded row: UTF-8 is the largest. */
  private inline val RowBytes = 30L

  /** The arrays of one gathered row: the largest kind is a wide decimal or a UUID. */
  private inline val GatheredRowBytes = 17L

  /** What the decoded chunk arrays for one chunk of `columns` columns take. */
  def working(columns: Int): Long =
    columns.toLong * RowBytes * ParquetChunkDecode.ChunkSize

  /** What the gathered output arrays for one chunk of `columns` columns take. */
  def gathered(columns: Int): Long =
    columns.toLong * GatheredRowBytes * ParquetChunkDecode.ChunkSize
