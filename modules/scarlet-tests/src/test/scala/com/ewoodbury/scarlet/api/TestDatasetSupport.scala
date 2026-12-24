package com.ewoodbury.scarlet.api

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.api.internal.{DatasetErasure, DatasetPlans}
import com.ewoodbury.scarlet.core.internal.{ExecutionService, Plan}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport

/**
 * Test-only stand-ins for legacy `Dataset` methods removed from the public API. They preserve the
 * same plan and partition-level coverage for internal suites.
 */
object TestDatasetSupport:

  def cogroup[K, V, W](
      left: Dataset[(K, V)],
      right: Dataset[(K, W)],
  ): Dataset[(K, (Iterable[V], Iterable[W]))] =
    DatasetPlans(Plan.CoGroupOp(DatasetErasure.kvPlan(left.plan), right.plan))

  def aggregate[A, B](dataset: Dataset[A], zero: B)(
      seqOp: (B, A) => B,
      combOp: (B, B) => B,
  ): B =
    ExecutionModuleSupport.initialize()
    val partitions = ExecutionService.get.executePartitions(dataset.plan)
    if partitions.forall(_.data.isEmpty) then zero
    else
      partitions
        .map(partition => partition.data.foldLeft(zero)(seqOp))
        .reduceOption(combOp)
        .getOrElse(zero)
