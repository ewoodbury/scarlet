package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.IntLongBinReduce

import Executor.Columns
import RunColumns.interpretAt
import RunNarrow.pairsOf

/**
 * Non-adding `reduceByKey` of an int key and a long value.
 *
 * The cast is the erasure boundary. [[AggregateBinding]] already required `(Long, Long) => Long`.
 * Addition does not reach this runner.
 */
private[execution] object IntLongBinColumns:

  def columns(
      child: PhysicalOp,
      reduceFunc: Any,
      selectedPartition: Option[Int],
      preserveAbsence: Boolean,
      ordinals: Set[Int],
  ): Columns =
    require(selectedPartition.isEmpty, "a partition selector cannot run an aggregate")
    // Named erasure boundary. The witness already required `(Long, Long) => Long`.
    @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
    val fn = reduceFunc.asInstanceOf[(Long, Long) => Long]
    val op = new IntLongBinReduce.LongBinOp:
      def apply(left: Long, right: Long): Long = fn(left, right)
    Columns.Pairs(
      IntLongBinReduce.byKey(
        pairsOf(interpretAt(child, selectedPartition, preserveAbsence, ordinals)),
        PhysicalPlanner.shuffleWidth,
        PhysicalPlanner.parallelism,
        PhysicalPlanner.batchSize,
        op,
      ),
    )
