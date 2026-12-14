package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.{
  ColumnBatch,
  ColumnarFallback,
  DistinctKernel,
  Float32Distinct,
}

/**
 * Runs a lowered `distinct`.
 *
 * A raw long or double scan keeps a null element as a clear bit. Every other child, including a
 * filter above that scan, is encoded by [[Executor.interpretAt]]. The kernel then hash-scatters
 * and dedupes. A selected partition is refused: distinct is not partition-preserving.
 */
private[execution] object DistinctColumns:

  def run(
      child: PhysicalOp,
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Executor.Columns =
    if (selectedPartition.nonEmpty) then
      throw new ColumnarFallback("a partition selector cannot run a distinct")
    val batches = input(child, preserveAbsence, ordinals)
    val width = ColumnarPlanner.shuffleWidth
    ExecutionRoute.distinctArm(child) match
      case ExecutionRoute.DistinctArm.Ints =>
        Executor.Columns.Ints(DistinctKernel.ints(batches, width))
      case ExecutionRoute.DistinctArm.Longs =>
        Executor.Columns.Longs(DistinctKernel.longs(batches, width))
      case ExecutionRoute.DistinctArm.Doubles =>
        Executor.Columns.Floats(DistinctKernel.doubles(batches, width))
      case ExecutionRoute.DistinctArm.Float32s =>
        Executor.Columns.Floats(Float32Distinct(batches, width))
      case ExecutionRoute.DistinctArm.Strings =>
        Executor.Columns.Strings(DistinctKernel.strings(batches, width))

  private def input(
      child: PhysicalOp,
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Vector[ColumnBatch] =
    child match
      case PhysicalOp.Scan(PhysicalOp.Kind.Longs, partitions) =>
        SourceEncode.encodeNullableLongs(partitions)
      case PhysicalOp.Scan(PhysicalOp.Kind.Floats, partitions) =>
        SourceEncode.encodeNullableDoubles(partitions)
      case PhysicalOp.Scan(PhysicalOp.Kind.Float32s, partitions) =>
        SourceEncode.encodeNullableFloat32s(partitions)
      case _ =>
        RunNarrow.batchesOf(
          Executor.interpretAt(child, None, preserveAbsence, ordinals),
        )
