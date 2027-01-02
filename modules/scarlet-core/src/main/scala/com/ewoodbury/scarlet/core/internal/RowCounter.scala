package com.ewoodbury.scarlet.core.internal

import com.ewoodbury.scarlet.core.Row

/**
 * Footer answers for plans whose row count does not fit an `Int` kernel. The parquet module
 * implements this. Execution loads it by name so the two modules stay independent. `None` means
 * the existing scan is still the answer.
 */
private[scarlet] trait RowCounter:

  /** A plan that already holds the answer, or `None` to run `plan`. */
  def replaced(plan: Plan[?]): Option[Plan[?]]

  /** A row count that must not be built, or `None` to count `plan` as before. */
  def counted(plan: Plan[?]): Option[Long]

  /** Distinct values of one column, or `None` to count them from the rows. */
  def distinct(plan: Plan[Row], ordinal: Int): Option[Long]
