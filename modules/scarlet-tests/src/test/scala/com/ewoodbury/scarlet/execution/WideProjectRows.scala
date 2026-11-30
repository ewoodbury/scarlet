package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.*

/**
 * Test oracle for a wide project. A project of a wide group runs the group oracle first. A project
 * above any other wide plan runs that plan first.
 */
private[execution] object WideProjectRows:

  def partitions(group: Plan.WideGroupOp, spec: Vector[(Int, String)]): Seq[Partition[WideRow]] =
    WidePack.checked(spec)
    WideGroupRows.partitions(group).map(part => WidePack.keep(part, spec))

  /** Named columns of a plan that already ran, such as a sort or a filter above a group. */
  def over(source: Plan[WideRow], spec: Vector[(Int, String)]): Seq[Partition[WideRow]] =
    WidePack.checked(spec)
    ExecutionService.get.executePartitions(source).map(part => WidePack.keep(part, spec))
