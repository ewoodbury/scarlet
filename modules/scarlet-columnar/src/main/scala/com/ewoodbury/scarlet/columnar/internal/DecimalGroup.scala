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

  /** The 18-digit limit, resolved once instead of per row. */
  private val maxLimit: Long = DecimalRules.pow10(DecimalRules.MaxPrecision)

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
  )(inline slotAt: Int => Int): Unit =
    val column = WideGroup.columnAt(batch, ordinal) match
      case found: DecimalColumn => found
      case other =>
        throw new IllegalStateException(
          s"column $ordinal is ${other.logicalType}, expected a decimal",
        )
    val words = column.validity.words
    val values = column.values
    val limit = maxLimit
    // An all-present column skips the per-row validity bit test entirely.
    if Validity.livePresent(words, batch.length) then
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
          note(slot, values(row), seenNow, lowNow, highNow, sumsNow, sumWanted, limit)
          if (keepPresent) then presentsNow(slot) += 1L
        row += 1
      }
    else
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
            note(slot, values(row), seenNow, lowNow, highNow, sumsNow, sumWanted, limit)
            if (keepPresent) then presentsNow(slot) += 1L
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
      limit: Long,
  ): Unit =
    if (!seen(slot)) then
      seen(slot) = true
      low(slot) = value
      high(slot) = value
      if (sumWanted) then
        if (value >= limit || value <= -limit) then refuse()
        sums(slot) = value
    else
      if (value < low(slot)) then low(slot) = value
      if (value > high(slot)) then high(slot) = value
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
