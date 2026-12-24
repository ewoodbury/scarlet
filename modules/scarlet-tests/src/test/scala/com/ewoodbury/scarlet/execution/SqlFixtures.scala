package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/** Shared input and expected-row builders for the SQL suites. */
object SqlFixtures:

  /** The wide inputs as a one-partition columnar collection. */
  def columns(inputs: WideInput*): Dataset[Row] =
    DatasetPlans.ofColumns(inputs.toVector, 1)

  /** The values as the expected one-column row list. */
  def ints(values: Int*): List[Vector[Cell]] =
    values.toList.map(v => Vector(Cell.Int32(v)))
