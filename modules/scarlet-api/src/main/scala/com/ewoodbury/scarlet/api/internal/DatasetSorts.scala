package com.ewoodbury.scarlet.api.internal

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.internal.Plan

/**
 * Sort transformations for [[Dataset]]. Mixed into [[Dataset]]; not a public type.
 */
private[scarlet] trait DatasetSorts[A]:
  self: Dataset[A] =>

  /**
   * Transformation: Sorts the collection by the specified key function, requiring a shuffle
   * operation. Returns a new Dataset representing the sorted data. Does not trigger computation.
   */
  def sortBy[B](keyFunc: A => B)(using ordering: Ordering[B]): Dataset[A] =
    DatasetHandles.make(Plan.SortByOp(DatasetHandles.plan(this), keyFunc, ordering))
