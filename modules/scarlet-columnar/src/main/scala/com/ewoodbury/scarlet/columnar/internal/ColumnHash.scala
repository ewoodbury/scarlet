package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.internal.CounterExceeded

/**
 * Mixing and sizing for the open-addressed columnar hash kernels.
 *
 * `tableSize` is a power of two, at least `max(16, rows * 2)`, and at most [[MaxCapacity]]. A
 * table that holds one slot per input row then stays at or under half full, so a single batch does
 * not rehash.
 */
private[scarlet] object ColumnHash:

  val MaxCapacity: Int = 1 << 30

  /** Next power-of-two capacity. Throws when `capacity` is already [[MaxCapacity]]. */
  def doubled(capacity: Int): Int =
    if (capacity >= MaxCapacity) then
      throw new CounterExceeded("join output", capacity.toLong, MaxCapacity.toLong)
    capacity << 1

  def tableSize(rows: Int): Int =
    val need =
      if (rows > (MaxCapacity >>> 1)) MaxCapacity
      else math.max(16, rows << 1)
    if (need >= MaxCapacity) MaxCapacity
    else nextPowerOfTwo(need)

  /** Smallest power of two at least `value`, or `1` for a value at most one. */
  def nextPowerOfTwo(value: Int): Int =
    if (value <= 1) then 1
    else 1 << (32 - Integer.numberOfLeadingZeros(value - 1))

  def mix(key: Int): Int =
    val first = (key ^ (key >>> 16)) * 0x7feb352d
    val second = (first ^ (first >>> 15)) * 0x846ca68b
    second ^ (second >>> 16)

  /** Fold an already-mixed int hash into a slot index. */
  def mixHash(hash: Int): Int =
    val mixed = hash * 0x9e3779b1
    mixed ^ (mixed >>> 16)

  /** Fold a long key into an int hash. */
  def mixLong(key: Long): Int =
    val mixed = key * 0x9e3779b97f4a7c15L
    val folded = mixed ^ (mixed >>> 32)
    folded.toInt

  /** Every live row is present, and the bitmap has no spare capacity past `length`. */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  def fullyPresent(column: Column): Boolean =
    val live = column.length
    if (live != column.validity.capacity) then false
    else
      val words = column.validity.words
      val fullWords = Validity.liveWords(live)
      var index = 0
      var dense = true
      while (index < fullWords && dense) {
        if (words(index) != -1L) then dense = false
        index += 1
      }
      val tail = Validity.tailBits(live)
      if (dense && tail != 0) then words(fullWords) == Validity.tailMask(tail) else dense

  def int32At(batch: ColumnBatch, ordinal: Int): Int32Column =
    ColumnKernel.asInt32(ColumnKernel.columnAt(batch, ordinal), ordinal)

  def int64At(batch: ColumnBatch, ordinal: Int): Int64Column =
    ColumnKernel.asInt64(ColumnKernel.columnAt(batch, ordinal), ordinal)

  def decimalAt(batch: ColumnBatch, ordinal: Int): DecimalColumn =
    ColumnKernel.columnAt(batch, ordinal) match
      case column: DecimalColumn => column
      case other =>
        throw new IllegalArgumentException(
          s"column $ordinal is ${other.logicalType}, expected Decimal",
        )

  /** One [[Validity.rangePresent]] per ordinal named by `mask`. Unset bits are not read. */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  def denseRange(batch: ColumnBatch, start: Int, length: Int, mask: Int): Boolean =
    var pending = mask
    var ordinal = 0
    var dense = true
    while (dense && pending != 0) {
      if ((pending & 1) != 0) then
        dense = Validity.rangePresent(int32At(batch, ordinal).validity, start, length)
      pending >>>= 1
      ordinal += 1
    }
    dense
