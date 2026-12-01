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

  def minDecimal(batches: Vector[ColumnBatch], ordinal: Int): Long =
    acrossDecimal(batches, ordinal, least = true)

  def maxDecimal(batches: Vector[ColumnBatch], ordinal: Int): Long =
    acrossDecimal(batches, ordinal, least = false)

  private def acrossInt(batches: Vector[ColumnBatch], ordinal: Int, least: Boolean): Int =
    var best = 0
    var seen = false
    var index = 0
    while (index < batches.length) {
      val found = extremumInt32(int32(batches(index), ordinal), least)
      found.foreach { value =>
        if (!seen || (least && value < best) || (!least && value > best)) then best = value
        seen = true
      }
      index += 1
    }
    best

  private def acrossLong(batches: Vector[ColumnBatch], ordinal: Int, least: Boolean): Long =
    var best = 0L
    var seen = false
    var index = 0
    while (index < batches.length) {
      val found = extremumInt64(int64(batches(index), ordinal), least)
      found.foreach { value =>
        if (!seen || (least && value < best) || (!least && value > best)) then best = value
        seen = true
      }
      index += 1
    }
    best

  private def acrossFloat(batches: Vector[ColumnBatch], ordinal: Int, least: Boolean): Float =
    var best = 0.0f
    var seen = false
    var index = 0
    while (index < batches.length) {
      val found = extremumFloat32(float32(batches(index), ordinal), least)
      found.foreach { value =>
        if (!seen || (least && value < best) || (!least && value > best)) then best = value
        seen = true
      }
      index += 1
    }
    best

  private def acrossDouble(batches: Vector[ColumnBatch], ordinal: Int, least: Boolean): Double =
    var best = 0.0
    var seen = false
    var index = 0
    while (index < batches.length) {
      val found = extremumFloat64(float64(batches(index), ordinal), least)
      found.foreach { value =>
        if (!seen || (least && value < best) || (!least && value > best)) then best = value
        seen = true
      }
      index += 1
    }
    best

  private def acrossDecimal(batches: Vector[ColumnBatch], ordinal: Int, least: Boolean): Long =
    var best = 0L
    var seen = false
    var index = 0
    while (index < batches.length) {
      val found = extremumDecimal(decimal(batches(index), ordinal), least)
      found.foreach { value =>
        if (!seen || (least && value < best) || (!least && value > best)) then best = value
        seen = true
      }
      index += 1
    }
    best

  private def extremumDecimal(column: DecimalColumn, least: Boolean): Option[Long] =
    scanInt64(column.values, column.validity.words, column.length, least)

  private def extremumInt32(column: Int32Column, least: Boolean): Option[Int] =
    val live = column.length
    val values = column.values
    if (live == 0) then None
    else if (Validity.livePresent(column.validity, live)) then
      var best = values(0)
      var row = 1
      while (row < live) {
        val value = values(row)
        if ((least && value < best) || (!least && value > best)) then best = value
        row += 1
      }
      Some(best)
    else scanInt32(values, column.validity.words, live, least)

  private def scanInt32(
      values: Array[Int],
      words: Array[Long],
      live: Int,
      least: Boolean,
  ): Option[Int] =
    var best = 0
    var seen = false
    var row = 0
    while (row < live) {
      if (Validity.isSet(words, row)) then
        val value = values(row)
        if (!seen || (least && value < best) || (!least && value > best)) then best = value
        seen = true
      row += 1
    }
    if (seen) then Some(best) else None

  private def extremumInt64(column: Int64Column, least: Boolean): Option[Long] =
    val live = column.length
    val values = column.values
    if (live == 0) then None
    else if (Validity.livePresent(column.validity, live)) then
      var best = values(0)
      var row = 1
      while (row < live) {
        val value = values(row)
        if ((least && value < best) || (!least && value > best)) then best = value
        row += 1
      }
      Some(best)
    else scanInt64(values, column.validity.words, live, least)

  private def scanInt64(
      values: Array[Long],
      words: Array[Long],
      live: Int,
      least: Boolean,
  ): Option[Long] =
    var best = 0L
    var seen = false
    var row = 0
    while (row < live) {
      if (Validity.isSet(words, row)) then
        val value = values(row)
        if (!seen || (least && value < best) || (!least && value > best)) then best = value
        seen = true
      row += 1
    }
    if (seen) then Some(best) else None

  private def extremumFloat32(column: Float32Column, least: Boolean): Option[Float] =
    val live = column.length
    val values = column.values
    if (live == 0) then None
    else if (Validity.livePresent(column.validity, live)) then
      var best = values(0)
      var row = 1
      while (row < live) {
        val value = values(row)
        if ((least && value < best) || (!least && value > best)) then best = value
        row += 1
      }
      Some(best)
    else scanFloat32(values, column.validity.words, live, least)

  private def scanFloat32(
      values: Array[Float],
      words: Array[Long],
      live: Int,
      least: Boolean,
  ): Option[Float] =
    var best = 0.0f
    var seen = false
    var row = 0
    while (row < live) {
      if (Validity.isSet(words, row)) then
        val value = values(row)
        if (!seen || (least && value < best) || (!least && value > best)) then best = value
        seen = true
      row += 1
    }
    if (seen) then Some(best) else None

  private def extremumFloat64(column: Float64Column, least: Boolean): Option[Double] =
    val live = column.length
    val values = column.values
    if (live == 0) then None
    else if (Validity.livePresent(column.validity, live)) then
      var best = values(0)
      var row = 1
      while (row < live) {
        val value = values(row)
        if ((least && value < best) || (!least && value > best)) then best = value
        row += 1
      }
      Some(best)
    else scanFloat64(values, column.validity.words, live, least)

  private def scanFloat64(
      values: Array[Double],
      words: Array[Long],
      live: Int,
      least: Boolean,
  ): Option[Double] =
    var best = 0.0
    var seen = false
    var row = 0
    while (row < live) {
      if (Validity.isSet(words, row)) then
        val value = values(row)
        if (!seen || (least && value < best) || (!least && value > best)) then best = value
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

  private def decimal(batch: ColumnBatch, ordinal: Int): DecimalColumn =
    ColumnKernel.columnAt(batch, ordinal) match
      case column: DecimalColumn => column
      case other =>
        throw new IllegalArgumentException(
          s"column $ordinal is ${other.logicalType}, expected Decimal",
        )

  private def float32(batch: ColumnBatch, ordinal: Int): Float32Column =
    ColumnKernel.columnAt(batch, ordinal) match
      case column: Float32Column => column
      case other =>
        throw new IllegalArgumentException(
          s"column $ordinal is ${other.logicalType}, expected Float32",
        )
