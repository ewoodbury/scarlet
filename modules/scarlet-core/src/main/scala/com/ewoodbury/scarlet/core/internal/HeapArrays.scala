package com.ewoodbury.scarlet.core.internal

/**
 * Is told each array that something holds on the heap, with the bytes the array takes. The same
 * array may be named more than once, and the receiver counts it once.
 */
private[scarlet] trait HeapArrays:
  def held(array: AnyRef, bytes: Long): Unit

  /** Is told `arrays`, which belong to `owner`. An owner can make some of its arrays later. */
  def within(@scala.annotation.unused owner: AnyRef)(arrays: HeapArrays => Unit): Unit =
    arrays(this)

private[scarlet] object HeapArrays:

  private inline val Header = 16L

  /**
   * What a heap array of `length` elements of `width` bytes takes, header and padding included. An
   * empty array counts as nothing, so an empty input passes any limit.
   */
  def bytes(length: Int, width: Int): Long =
    if length == 0 then 0L else (Header + length.toLong * width + 7L) & ~7L

  /**
   * A reference takes four bytes while the heap is under 32 GB, which is where the JVM packs it.
   */
  val Reference: Int = if Runtime.getRuntime.maxMemory < (32L << 30) then 4 else 8

  /** An object with one reference. */
  inline val Object = 16L

  /** A string object without its characters: the object, and the header of its byte array. */
  inline val EmptyString = 40L
