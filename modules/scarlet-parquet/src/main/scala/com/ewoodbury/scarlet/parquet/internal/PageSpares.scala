package com.ewoodbury.scarlet.parquet.internal

import com.ewoodbury.scarlet.core.internal.{HeapArrays, MemoryScope, Reservation}

/**
 * Page arrays that the readers of one scan use again. Filling a new array costs about as much as
 * reading the page into it, because the JVM clears it first. Holds no more arrays than pages were
 * open at once. Any thread may call it.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[parquet] final class PageSpares:
  // Every array made here, handed out or not.
  private val reserved = new Reservation(MemoryScope.current)
  private var held = new Array[Array[Byte]](8)
  private var count = 0

  def give(page: Array[Byte]): Unit = synchronized {
    if page.length > 0 then
      if count == held.length then held = java.util.Arrays.copyOf(held, count * 2)
      held(count) = page
      count += 1
  }

  /** The smallest spare that holds `size` bytes, or a new array in place of the largest one. */
  def take(size: Int): Array[Byte] =
    // Pages of one column differ a little in size.
    val length = size + (size >> 3)
    // Clearing a new array takes long, and other threads do not wait for it.
    find(size, length).getOrElse(new Array[Byte](length))

  /** A spare that holds `size` bytes. Without one, a new array of `length` bytes is counted. */
  private def find(size: Int, length: Int): Option[Array[Byte]] = synchronized {
    var best = -1
    var largest = -1
    var i = 0
    while i < count do
      val spare = held(i).length
      if spare >= size && (best < 0 || spare < held(best).length) then best = i
      if largest < 0 || spare > held(largest).length then largest = i
      i += 1
    if best >= 0 then Some(remove(best))
    else
      val gone = if largest >= 0 then HeapArrays.bytes(remove(largest).length, 1) else 0L
      reserved.add(HeapArrays.bytes(length, 1) - gone)
      None
  }

  /** Counts an array of `length` bytes that is not a page, in place of one of `before` bytes. */
  def count(length: Int, before: Int): Unit = synchronized {
    reserved.add(HeapArrays.bytes(length, 1) - HeapArrays.bytes(before, 1))
  }

  /** Lets go of the arrays that are not in use. */
  def shed(): Unit = synchronized {
    while count > 0 do reserved.add(-HeapArrays.bytes(remove(count - 1).length, 1))
  }

  /** Gives back what is reserved. No reader takes a page after this. */
  def close(): Unit = synchronized(reserved.close())

  private def remove(at: Int): Array[Byte] =
    val found = held(at)
    count -= 1
    held(at) = held(count)
    held(count) = Array.emptyByteArray
    found
