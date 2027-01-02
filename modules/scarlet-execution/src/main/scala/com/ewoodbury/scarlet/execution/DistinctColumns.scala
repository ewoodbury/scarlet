package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.{
  ColumnBatch,
  ColumnHash,
  ColumnarFallback,
  DistinctKernel,
  Float32Distinct,
}
import com.ewoodbury.scarlet.core.internal.CounterExceeded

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
    // The kernel hash-scatters the input, concatenates each bucket, dedupes it with a hash set,
    // and gathers the survivors. Reserve that working set once per call; `withReservation`
    // releases it when the kernel returns or fails, and a refused reservation fails the query
    // rather than spilling.
    PhysicalPlanner.activeQueryContext.memory.withReservation(estimate(batches)) {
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
    }

  /** Input batches, scattered bucket slices, concatenated bucket, and output, plus the set. */
  private def estimate(batches: Vector[ColumnBatch]): Long =
    val total = batches.iterator.map(_.length.toLong).sum
    if total > Int.MaxValue.toLong then
      throw new CounterExceeded("distinct input", total, Int.MaxValue.toLong)
    val rows = total.toInt
    val retained = WideOrderSpill.retainedBytes(rows, 1)
    4L * retained + 8L * ColumnHash.tableSize(rows)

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
