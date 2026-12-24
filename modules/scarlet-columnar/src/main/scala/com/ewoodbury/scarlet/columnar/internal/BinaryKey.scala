package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.BinaryBytes

/**
 * Shared equality, hashing, and ordering for Binary and Uuid keys.
 *
 * Binary compares as unsigned bytes, shorter prefix first, the order DuckDB uses for blobs. Uuid
 * compares the most significant long as unsigned, then the least significant long as unsigned, the
 * order DuckDB uses for UUIDs. Equality and hashing agree across the sort, group, join, window,
 * and distinct kernels.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object BinaryKey:

  def compareBinary(
      left: Array[Byte],
      leftFrom: Int,
      leftUntil: Int,
      right: Array[Byte],
      rightFrom: Int,
      rightUntil: Int,
  ): Int =
    val leftLength = leftUntil - leftFrom
    val rightLength = rightUntil - rightFrom
    val common = math.min(leftLength, rightLength)
    var index = 0
    var compared = 0
    while compared == 0 && index < common do
      val a = left(leftFrom + index) & 0xff
      val b = right(rightFrom + index) & 0xff
      if a < b then compared = -1
      else if a > b then compared = 1
      index += 1
    if compared != 0 then compared else Integer.compare(leftLength, rightLength)

  def compareBytes(left: BinaryBytes, right: BinaryBytes): Int =
    val a = left.toArray
    val b = right.toArray
    compareBinary(a, 0, a.length, b, 0, b.length)

  /** Unsigned bytes, then unsigned least significant bits. */
  def compareUuid(leftMsb: Long, leftLsb: Long, rightMsb: Long, rightLsb: Long): Int =
    val high = java.lang.Long.compareUnsigned(leftMsb, rightMsb)
    if high != 0 then high else java.lang.Long.compareUnsigned(leftLsb, rightLsb)

  /** `Arrays.hashCode` over `[from, until)`. JDK 17 has no range overload. */
  def hashBinary(bytes: Array[Byte], from: Int, until: Int): Int =
    var hash = 1
    var index = from
    while index < until do
      hash = 31 * hash + bytes(index)
      index += 1
    hash

  def hashUuid(msb: Long, lsb: Long): Int =
    31 * java.lang.Long.hashCode(msb) + java.lang.Long.hashCode(lsb)
