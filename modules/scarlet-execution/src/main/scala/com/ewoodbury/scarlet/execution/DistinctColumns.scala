package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.{
  ColumnBatch,
  ColumnarFallback,
  DistinctKernel,
  Float32Distinct,
}

/**
 * Runs a lowered `distinct`.
 *
 * A raw long or double scan keeps a null element as a clear bit. Every other child, including a
 * filter above that scan, is encoded by [[RunColumns.interpretAt]]. The kernel then hash-scatters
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
    val width = PhysicalPlanner.shuffleWidth
    KindTable.distinctArm(child) match
      case KindTable.DistinctArm.Ints =>
        Executor.Columns.Ints(DistinctKernel.ints(batches, width))
      case KindTable.DistinctArm.Longs =>
        Executor.Columns.Longs(DistinctKernel.longs(batches, width))
      case KindTable.DistinctArm.Doubles =>
        Executor.Columns.Floats(DistinctKernel.doubles(batches, width))
      case KindTable.DistinctArm.Float32s =>
        Executor.Columns.Floats(Float32Distinct(batches, width))
      case KindTable.DistinctArm.Strings =>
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
          RunColumns.interpretAt(child, None, preserveAbsence, ordinals),
        )
