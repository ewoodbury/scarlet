package com.ewoodbury.scarlet.parquet.internal

/**
 * Page arrays one reader uses again. Filling a new array costs about as much as reading the page
 * into it, because the JVM clears it first. Holds no more arrays than pages were open at once.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[parquet] final class PageSpares:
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
      if largest >= 0 then { val _ = remove(largest) }
      // Pages of one column differ a little in size.
      new Array[Byte](size + (size >> 3))

  private def remove(at: Int): Array[Byte] =
    val found = held(at)
    count -= 1
    held(at) = held(count)
    held(count) = Array.emptyByteArray
    found
