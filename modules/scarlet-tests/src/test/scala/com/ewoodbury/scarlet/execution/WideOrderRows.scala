package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.*

/**
 * Test oracle for a wide sort or limit. Production stages use the [[WideOrder]] kernel when it
 * applies, and [[WideOrderStages.sortRows]] for keys that kernel does not cover. This walk
 * materializes the child and uses the same comparators so a stage graph can be checked against it.
 */
private[execution] object WideOrderRows:

  def sort(op: Plan.WideSortOp): Seq[Partition[WideRow]] =
    val parts = ExecutionService.get.executePartitions(op.source)
    val rows = parts.flatMap(_.data).toVector
    val fields = schema(op.source, rows)
    Seq(Partition(WideOrderStages.sortRows(rows, op.keys, fields)))

  def limit(op: Plan.WideLimitOp): Seq[Partition[WideRow]] =
    val parts = ExecutionService.get.executePartitions(op.source)
    val rows = parts.iterator.flatMap(_.data.iterator).toVector
    require(op.count >= 0, "limit must not be negative")
    require(op.skip >= 0, "offset must not be negative")
    Seq(Partition(rows.iterator.drop(op.skip).take(op.count).toVector))

  private def schema(plan: Plan[WideRow], rows: Vector[WideRow]): Vector[ColumnField] =
    WideFields.known(plan).orElse(rows.headOption.map(_.fields)).getOrElse {
      throw new IllegalArgumentException("wide sort has no schema")
    }
