package com.ewoodbury.scarlet.columnar

/**
 * Minimum and maximum of one column across finished batches.
 *
 * Null slots are skipped. An empty column, or a column of only nulls, is zero of that column's
 * type. The scan of each column is its own loop. A present value of zero is a real result.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
object ColumnExtremum:

  def minInt32(batches: Vector[ColumnBatch], ordinal: Int): Int =
    acrossInt(batches, ordinal, least = true)

  def maxInt32(batches: Vector[ColumnBatch], ordinal: Int): Int =
    acrossInt(batches, ordinal, least = false)

  def minInt64(batches: Vector[ColumnBatch], ordinal: Int): Long =
    acrossLong(batches, ordinal, least = true)

  def maxInt64(batches: Vector[ColumnBatch], ordinal: Int): Long =
    acrossLong(batches, ordinal, least = false)

  def minFloat32(batches: Vector[ColumnBatch], ordinal: Int): Float =
    acrossFloat(batches, ordinal, least = true)

  def maxFloat32(batches: Vector[ColumnBatch], ordinal: Int): Float =
    acrossFloat(batches, ordinal, least = false)

  def minFloat64(batches: Vector[ColumnBatch], ordinal: Int): Double =
    acrossDouble(batches, ordinal, least = true)

  def maxFloat64(batches: Vector[ColumnBatch], ordinal: Int): Double =
    acrossDouble(batches, ordinal, least = false)

  // One method per kind; across and extremum expand into each, so each scan is its own loop over
  // its own primitive array, and less is that kind's primitive compare.
  private def acrossInt(batches: Vector[ColumnBatch], ordinal: Int, least: Boolean): Int =
    across(batches, least, 0)(_ < _) { batch =>
      val column = int32(batch, ordinal)
      extremum(column.values, column.validity, column.length, least, 0)(_ < _)
    }

  private def acrossLong(batches: Vector[ColumnBatch], ordinal: Int, least: Boolean): Long =
    across(batches, least, 0L)(_ < _) { batch =>
      val column = int64(batch, ordinal)
      extremum(column.values, column.validity, column.length, least, 0L)(_ < _)
    }

  private def acrossFloat(batches: Vector[ColumnBatch], ordinal: Int, least: Boolean): Float =
    across(batches, least, 0.0f)(_ < _) { batch =>
      val column = float32(batch, ordinal)
      extremum(column.values, column.validity, column.length, least, 0.0f)(_ < _)
    }

  private def acrossDouble(batches: Vector[ColumnBatch], ordinal: Int, least: Boolean): Double =
    across(batches, least, 0.0)(_ < _) { batch =>
      val column = float64(batch, ordinal)
      extremum(column.values, column.validity, column.length, least, 0.0)(_ < _)
    }

  /** The best of each batch's `found` value; `zero` when no batch has one. */
  private inline def across[A](batches: Vector[ColumnBatch], least: Boolean, zero: A)(
      inline less: (A, A) => Boolean,
  )(inline found: ColumnBatch => Option[A]): A =
    var best = zero
    var seen = false
    var index = 0
    while (index < batches.length) {
      found(batches(index)).foreach { value =>
        if (!seen || (least && less(value, best)) || (!least && less(best, value))) then
          best = value
        seen = true
      }
      index += 1
    }
    best

  /** A fully present column skips the validity test; otherwise each slot checks its bit. */
  private inline def extremum[A](
      values: Array[A],
      validity: Validity,
      live: Int,
      least: Boolean,
      zero: A,
  )(inline less: (A, A) => Boolean): Option[A] =
    if (live == 0) then None
    else if (Validity.livePresent(validity, live)) then
      var best = values(0)
      var row = 1
      while (row < live) {
        val value = values(row)
        if ((least && less(value, best)) || (!least && less(best, value))) then best = value
        row += 1
      }
      Some(best)
    else
      val words = validity.words
      var best = zero
      var seen = false
      var row = 0
      while (row < live) {
        if (Validity.isSet(words, row)) then
          val value = values(row)
          if (!seen || (least && less(value, best)) || (!least && less(best, value))) then
            best = value
          seen = true
        row += 1
      }
      if (seen) then Some(best) else None

  private def int32(batch: ColumnBatch, ordinal: Int): Int32Column =
    ColumnKernel.asInt32(ColumnKernel.columnAt(batch, ordinal), ordinal)

  private def int64(batch: ColumnBatch, ordinal: Int): Int64Column =
    ColumnKernel.asInt64(ColumnKernel.columnAt(batch, ordinal), ordinal)

  private def float64(batch: ColumnBatch, ordinal: Int): Float64Column =
    ColumnKernel.asFloat64(ColumnKernel.columnAt(batch, ordinal), ordinal)

  private def float32(batch: ColumnBatch, ordinal: Int): Float32Column =
    ColumnKernel.columnAt(batch, ordinal) match
      case column: Float32Column => column
      case other =>
        throw new IllegalArgumentException(
          s"column $ordinal is ${other.logicalType}, expected Float32",
        )
