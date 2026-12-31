package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.internal.*

/**
 * Sums of one column with no key, one short method per width so that each compiles early in a
 * query's first run.
 *
 * `whole` is true when every row is present. A long total refuses signed overflow instead of
 * wrapping. A batch whose values are too small to overflow is added first and checked once.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[columnar] object ZeroSums:

  def ints(
      values: Array[Int],
      words: Array[Long],
      length: Int,
      whole: Boolean,
      start: Long,
  ): Long =
    var total = 0L
    var row = 0
    if whole then
      while row < length do
        total += values(row)
        row += 1
    else
      while row < length do
        if Validity.isSet(words, row) then total += values(row)
        row += 1
    // Fewer than 2^31 ints add up to less than 2^62.
    checkedAdd(start, total)

  def longs(
      values: Array[Long],
      words: Array[Long],
      length: Int,
      whole: Boolean,
      start: Long,
  ): Long =
    if whole && small(DecimalGroup.magnitude(values, length), length) then
      checkedAdd(start, plain(values, length))
    else
      var total = start
      var row = 0
      while row < length do
        if whole || Validity.isSet(words, row) then total = checkedAdd(total, values(row))
        row += 1
      total

  /** `length` values of at most `magnitude` add up to less than 2^63. */
  private def small(magnitude: Long, length: Int): Boolean =
    magnitude > 0L && magnitude < Long.MaxValue / length

  /** The wrapping sum of the first `length` values. */
  def plain(values: Array[Long], length: Int): Long =
    var total = 0L
    var row = 0
    while row < length do
      total += values(row)
      row += 1
    total

  def floats(
      values: Array[Float],
      words: Array[Long],
      length: Int,
      whole: Boolean,
      start: Double,
  ): Double =
    var total = start
    var row = 0
    while row < length do
      if whole || Validity.isSet(words, row) then total += values(row).toDouble
      row += 1
    total

  def doubles(
      values: Array[Double],
      words: Array[Long],
      length: Int,
      whole: Boolean,
      start: Double,
  ): Double =
    var total = start
    var row = 0
    while row < length do
      if whole || Validity.isSet(words, row) then total += values(row)
      row += 1
    total

  /** A `Long` add that refuses signed overflow instead of wrapping. */
  def checkedAdd(current: Long, value: Long): Long =
    val total = current + value
    if ((total ^ current) & (total ^ value)) < 0L then
      throw ScarletFailure.user("sum overflows 64-bit integer")
    total
