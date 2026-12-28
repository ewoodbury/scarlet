package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/**
 * 1e5 and 1e6 wide group, sort, and join pins. Not part of `sbt test` or the pull-request gates.
 * Run with `make test-parity-scale`, or the nightly and manual `Plan parity scale` workflow. That
 * workflow does not run 1e7.
 *
 * A small DuckDB conformance slice lives in TestDuckConformance. A Postgres oracle is still
 * deferred.
 */
object PlanParityScale:

  private val SourcePartitions: Int = 4
  private val ShufflePartitions: Int = 4
  // ClusteredGroup folds ordered keys (k = 0 until rows across 4 non-overlapping batches) in
  // threadPoolSize = 2 runs without a shuffle exchange, yielding 2 output partitions.
  private val ClusteredGroupPartitions: Int = 2

  def main(args: Array[String]): Unit =
    ExecutionModuleSupport.initialize()
    val original = EngineConfig.get
    EngineConfig.set(
      original.copy(
        columnarExecution = true,
        columnarBatchSize = 8192,
        threadPoolSize = 2,
        defaultPartitions = ShufflePartitions,
        spillEnabled = false,
      ),
    )
    try
      val cases = List(
        Case(
          "group-1e5",
          group(100000),
          false,
          ClusteredGroupPartitions,
          PlanParityChecksums.ScaleGroup1e5,
          PlanParityChecksums.ScaleGroupShape,
        ),
        Case(
          "group-1e6",
          group(1000000),
          false,
          ClusteredGroupPartitions,
          PlanParityChecksums.ScaleGroup1e6,
          PlanParityChecksums.ScaleGroupShape,
        ),
        Case(
          "sort-1e5",
          sort(100000),
          true,
          1,
          PlanParityChecksums.ScaleSort1e5,
          PlanParityChecksums.ScaleSortShape,
        ),
        Case(
          "sort-1e6",
          sort(1000000),
          true,
          1,
          PlanParityChecksums.ScaleSort1e6,
          PlanParityChecksums.ScaleSortShape,
        ),
        Case(
          "join-1e5",
          join(100000),
          false,
          ShufflePartitions,
          PlanParityChecksums.ScaleJoin1e5,
          PlanParityChecksums.ScaleJoinShape,
        ),
        Case(
          "join-1e6",
          join(1000000),
          false,
          ShufflePartitions,
          PlanParityChecksums.ScaleJoin1e6,
          PlanParityChecksums.ScaleJoinShape,
        ),
      )
      val failures = cases.flatMap(check)
      if (failures.nonEmpty) then
        failures.foreach(message => System.err.println(message))
        sys.exit(1)
    finally
      ScarletRuntime.get.shuffle.clear()
      EngineConfig.set(original)

  private final case class Case(
      name: String,
      collection: Dataset[Row],
      ordered: Boolean,
      partitions: Int,
      checksum: Long,
      shape: String,
  )

  private def check(item: Case): List[String] =
    val run = PlanParity.runWide(item.collection, item.ordered)
    println(
      s"${item.name} checksum=${run.checksum} partitions=${run.partitions} shape=${run.shape} " +
        s"batches=${run.batches} columnar=${run.stayedColumnar}",
    )
    val path =
      if (run.stayedColumnar) then Nil else List(s"${item.name} left the columnar path")
    val parts =
      if (run.partitions == item.partitions) then Nil
      else List(s"${item.name} partitions ${run.partitions} wanted ${item.partitions}")
    val sums =
      if (run.checksum == item.checksum) then Nil
      else List(s"${item.name} checksum ${run.checksum} wanted ${item.checksum}")
    val shapes =
      if (run.shape.compareTo(item.shape) == 0) then Nil
      else List(s"${item.name} shape ${run.shape} wanted ${item.shape}")
    path ++ parts ++ sums ++ shapes

  private def table(rows: Int, payload: Int => Int): Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array.tabulate(rows)(identity)),
        WideInput.ints("q", Array.tabulate(rows)(payload)),
      ),
      SourcePartitions,
    )

  private def group(rows: Int) =
    table(rows, row => row % 17).groupColumns(0, 1)

  private def sort(rows: Int) =
    table(rows, row => rows - row).sortColumn(0, descending = false)

  private def join(rows: Int) =
    table(rows, row => row * 2).joinColumns(table(rows, row => row * 3), 0, 0)
