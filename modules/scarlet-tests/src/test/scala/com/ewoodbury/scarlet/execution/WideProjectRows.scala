package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.*

/**
 * Test oracle for a wide project. Selects fields and cells by ordinal on plain rows. A project of
 * a wide group runs the group oracle first.
 */
private[execution] object WideProjectRows:

  def partitions(group: Plan.WideGroupOp, spec: Vector[(Int, String)]): Seq[Partition[WideRow]] =
    check(spec)
    WideGroupRows.partitions(group).map(part => project(part, spec))

  /** Named columns of a plan that already ran, such as a sort or a filter above a group. */
  def over(source: Plan[WideRow], spec: Vector[(Int, String)]): Seq[Partition[WideRow]] =
    check(spec)
    ExecutionService.get.executePartitions(source).map(part => project(part, spec))

  private def check(spec: Vector[(Int, String)]): Unit =
    require(spec.nonEmpty, "project needs a column")
    val names = spec.map(_._2)
    require(names.forall(_.nonEmpty), "column name must not be empty")
    require(names.distinct.size == names.size, "column names must be unique")
    val ordinals = spec.map(_._1)
    require(ordinals.distinct.size == ordinals.size, "project ordinals must be unique")

  private def project(part: Partition[WideRow], spec: Vector[(Int, String)]): Partition[WideRow] =
    Partition(part.data.iterator.toVector.map(row => project(row, spec)))

  private def project(row: WideRow, spec: Vector[(Int, String)]): WideRow =
    WideRow(
      spec.map { (ordinal, name) => fieldAt(row, ordinal).copy(name = name) },
      spec.map { (ordinal, _) => cellAt(row, ordinal) },
    )

  private def fieldAt(row: WideRow, ordinal: Int): ColumnField =
    row.fields.lift(ordinal).getOrElse {
      throw new IllegalArgumentException(s"column $ordinal outside width ${row.fields.size}")
    }

  private def cellAt(row: WideRow, ordinal: Int): Cell =
    row.cells.lift(ordinal).getOrElse {
      throw new IllegalArgumentException(s"column $ordinal outside width ${row.cells.size}")
    }
