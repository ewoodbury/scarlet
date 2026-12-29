package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.internal.DecimalRules

/**
 * Decimal measure notes for [[WideGroup]].
 *
 * A null measure counts and is not a sum, min, or max. Sum keeps the unscaled long, skips nulls,
 * and refuses a 19th digit. Min and max compare the unscaled long and do not sum, so a min of
 * values that would overflow a sum still succeeds.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Var",
    "org.wartremover.warts.MutableDataStructures",
  ),
)
private[columnar] object DecimalGroup:

  /** The 18-digit limit, resolved once instead of per row. A sum stays below it. */
  val MaxSum: Long = DecimalRules.pow10(DecimalRules.MaxPrecision)

  inline def rows(
      batch: ColumnBatch,
      ordinal: Int,
      inline counts: Array[Long],
      inline seen: Array[Boolean],
      inline low: Array[Long],
      inline high: Array[Long],
      inline sums: Array[Long],
      inline presents: Array[Long],
      keepPresent: Boolean,
      sumWanted: Boolean,
      wantMin: Boolean,
      wantMax: Boolean,
  )(inline slotAt: Int => Int): Unit =
    val column = WideGroup.columnAt(batch, ordinal) match
      case found: DecimalColumn => found
      case other =>
        throw new IllegalStateException(
          s"column $ordinal is ${other.logicalType}, expected a decimal",
        )
    val words = column.validity.words
    val values = column.values
    val limit = MaxSum
    var row = 0
    while (row < batch.length) {
      val slot = slotAt(row)
      if (slot >= 0) then
        // Finding the slot can grow the key table and replace these arrays.
        val countsNow = counts
        val seenNow = seen
        val lowNow = low
        val highNow = high
        val sumsNow = sums
        val presentsNow = presents
        countsNow(slot) += 1L
        if (Validity.isSet(words, row)) then
          note(
            slot,
            values(row),
            seenNow,
            lowNow,
            highNow,
            sumsNow,
            sumWanted,
            wantMin,
            wantMax,
            limit,
          )
          if (keepPresent) then presentsNow(slot) += 1L
      row += 1
    }

  /**
   * Every bit set in the magnitude of some of the first `rows` values, so at least the largest.
   */
  def magnitude(values: Array[Long], rows: Int): Long =
    var bits = 0L
    var row = 0
    while (row < rows) {
      val value = values(row)
      bits |= value ^ (value >> 63)
      row += 1
    }
    // The complement of a negative value is one less than its magnitude.
    bits + 1L

  /**
   * The most a sum that is at most `held` can be after `rows` more values of `magnitude`, or -1
   * when that is not below `limit`.
   */
  def reach(held: Long, magnitude: Long, rows: Int, limit: Long): Long =
    if (held < 0L || magnitude < 0L || magnitude > (limit - held) / math.max(rows, 1) - 1L) then
      -1L
    else held + magnitude * rows

  /** Sums present values into slots already found. The caller knows that no sum can overflow. */
  def addAll(
      values: Array[Long],
      slots: Array[Int],
      rows: Int,
      counts: Array[Long],
      seen: Array[Boolean],
      sums: Array[Long],
  ): Unit =
    var row = 0
    while (row < rows) {
      val slot = slots(row)
      if (slot >= 0) then
        counts(slot) += 1L
        seen(slot) = true
        sums(slot) += values(row)
      row += 1
    }

  /** The sums of [[addAll]] alone, for rows that all have a slot. */
  def sumAll(values: Array[Long], slots: Array[Int], rows: Int, sums: Array[Long]): Unit =
    var row = 0
    while (row < rows) {
      sums(slots(row)) += values(row)
      row += 1
    }

  /** [[sumAll]] for an int column. */
  def sumInts(values: Array[Int], slots: Array[Int], rows: Int, sums: Array[Long]): Unit =
    var row = 0
    while (row < rows) {
      sums(slots(row)) += values(row)
      row += 1
    }

  /** [[addAll]] for an int column. */
  def addInts(
      values: Array[Int],
      slots: Array[Int],
      rows: Int,
      counts: Array[Long],
      seen: Array[Boolean],
      sums: Array[Long],
  ): Unit =
    var row = 0
    while (row < rows) {
      val slot = slots(row)
      if (slot >= 0) then
        counts(slot) += 1L
        seen(slot) = true
        sums(slot) += values(row)
      row += 1
    }

  /** [[addAll]] for values that are all zero. */
  def noteAll(slots: Array[Int], rows: Int, counts: Array[Long], seen: Array[Boolean]): Unit =
    var row = 0
    while (row < rows) {
      val slot = slots(row)
      if (slot >= 0) then
        counts(slot) += 1L
        seen(slot) = true
      row += 1
    }

  /** Counts every row, and in `presents` each row whose bit is set. */
  def notePresent(
      words: Array[Long],
      slots: Array[Int],
      rows: Int,
      counts: Array[Long],
      seen: Array[Boolean],
      presents: Array[Long],
  ): Unit =
    var row = 0
    while (row < rows) {
      val slot = slots(row)
      if (slot >= 0) then
        counts(slot) += 1L
        if (Validity.isSet(words, row)) then
          seen(slot) = true
          presents(slot) += 1L
      row += 1
    }

  def countAll(slots: Array[Int], rows: Int, counts: Array[Long]): Unit =
    var row = 0
    while (row < rows) {
      val slot = slots(row)
      if (slot >= 0) then counts(slot) += 1L
      row += 1
    }

  private def note(
      slot: Int,
      value: Long,
      seen: Array[Boolean],
      low: Array[Long],
      high: Array[Long],
      sums: Array[Long],
      sumWanted: Boolean,
      wantMin: Boolean,
      wantMax: Boolean,
      limit: Long,
  ): Unit =
    if (!seen(slot)) then
      seen(slot) = true
      if (wantMin) then low(slot) = value
      if (wantMax) then high(slot) = value
      if (sumWanted) then
        if (value >= limit || value <= -limit) then refuse()
        sums(slot) = value
    else
      if (wantMin && value < low(slot)) then low(slot) = value
      if (wantMax && value > high(slot)) then high(slot) = value
      if (sumWanted) then add(slot, value, sums, limit)

  private def add(slot: Int, value: Long, sums: Array[Long], limit: Long): Unit =
    val current = sums(slot)
    val total = current + value
    // Signed overflow: the sum changed sign away from both operands.
    if (((total ^ current) & (total ^ value)) < 0L || total >= limit || total <= -limit) then
      refuse()
    sums(slot) = total

  private def refuse(): Nothing =
    throw new IllegalArgumentException(
      s"decimal value does not fit precision ${DecimalRules.MaxPrecision}",
    )
