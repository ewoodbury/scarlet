package com.ewoodbury.scarlet.api.internal

import com.ewoodbury.scarlet.api.*
import com.ewoodbury.scarlet.core.internal.Plan

/**
 * Sum of an `Int` or `Long` column as a `Long`, a `Double` as a `Double`, or a `Float` as a
 * `Float`.
 */
private[scarlet] trait DatasetSum[A, R]:
  def apply(plan: Plan[A]): R

private[scarlet] object DatasetSum:
  given DatasetSum[Int, Long] with
    def apply(plan: Plan[Int]): Long = DatasetService.get.sumInt(plan)

  given DatasetSum[Long, Long] with
    def apply(plan: Plan[Long]): Long = DatasetService.get.sumLong(plan)

  given DatasetSum[Double, Double] with
    def apply(plan: Plan[Double]): Double = DatasetService.get.sumDouble(plan)

  given DatasetSum[Float, Float] with
    def apply(plan: Plan[Float]): Float = DatasetService.get.sumFloat(plan)
