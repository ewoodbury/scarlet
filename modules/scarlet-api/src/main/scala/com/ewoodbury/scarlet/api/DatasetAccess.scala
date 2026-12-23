package com.ewoodbury.scarlet.api

import com.ewoodbury.scarlet.core.Plan

/**
 * Scala-visible delegate for the package-private Java [[DatasetBridge]], so the internal plan
 * holders in `api.internal` can build datasets and read plans without a public bridge.
 */
private[scarlet] object DatasetAccess:
  def make[A](plan: Plan[A]): Dataset[A] = DatasetBridge.make(plan)

  def plan[A](dataset: Dataset[A]): Plan[A] = DatasetBridge.plan(dataset)
