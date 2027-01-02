package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.internal.DecimalRules

/**
 * Decimal to double for a narrow decimal. Up to 2^53 the unscaled long and the power of ten are
 * both exact doubles, so one IEEE division gives the correctly rounded value without BigDecimal.
 * Larger magnitudes keep [[DecimalRules.toDouble]]'s correct rounding.
 */
private[columnar] object DecimalFast:

  private val ExactLimit = 1L << 53

  private val PowersOfTen: Array[Double] =
    Array[Double](1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14,
      1e15, 1e16, 1e17, 1e18)

  def toDouble(unscaled: Long, scale: Int): Double =
    require(scale >= 0 && scale <= DecimalRules.MaxPrecision, s"decimal power $scale")
    if scale == 0 then unscaled.toDouble
    else if unscaled >= -ExactLimit && unscaled <= ExactLimit then
      unscaled.toDouble / PowersOfTen(scale)
    else DecimalRules.toDouble(unscaled, scale)
