package com.ewoodbury.scarlet.columnar.internal

/**
 * Float and double to integer, the way DuckDB does: round half to even on the exact binary value,
 * then fit the target. A value that does not fit after rounding, and a NaN or an infinity, refuses
 * by naming the value and the kind.
 */
private[scarlet] object CastRounding:

  /** Half to even, then the INT32 fit. */
  def toInt(value: Double): Int =
    val rounded = Math.rint(value)
    if (value.isNaN || value.isInfinite || rounded < -2147483648.0 || rounded > 2147483647.0) then
      throw new IllegalArgumentException(s"$value does not fit in an INT32")
    rounded.toInt

  /** Half to even, then the INT64 fit. */
  def toLong(value: Double): Long =
    val rounded = Math.rint(value)
    if (
        value.isNaN || value.isInfinite || rounded < -9223372036854775808.0 ||
        rounded >= 9223372036854775808.0
      )
    then throw new IllegalArgumentException(s"$value does not fit in an INT64")
    rounded.toLong
