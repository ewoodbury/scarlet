package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.*

/**
 * Drops columns on the row path. A project of a wide group runs in [[WideGroupRows]]. A project
 * above any other wide plan runs that plan first. A project over a scan stays a stage.
 */
private[execution] object WideProjectRows:

  def partitions(group: Plan.WideGroupOp, spec: Vector[(Int, String)]): Seq[Partition[WideRow]] =
    checked(spec)
    kept(WideGroupRows.partitions(group), spec)

  /** Named columns of a plan that already ran, such as a sort or a filter above a group. */
  def over(source: Plan[WideRow], spec: Vector[(Int, String)]): Seq[Partition[WideRow]] =
    checked(spec)
    kept(ExecutionService.get.executePartitions(source), spec)

  private[execution] def checked(spec: Vector[(Int, String)]): Unit =
    require(spec.nonEmpty, "project needs a column")
    val names = spec.map(_._2)
    require(names.forall(_.nonEmpty), "column name must not be empty")
    require(names.distinct.size == names.size, "column names must be unique")
    val ordinals = spec.map(_._1)
    require(ordinals.distinct.size == ordinals.size, "project ordinals must be unique")

  private def kept(
      parts: Seq[Partition[WideRow]],
      spec: Vector[(Int, String)],
  ): Seq[Partition[WideRow]] =
    parts.map { part =>
      Partition(part.data.map(row => project(row, spec)))
    }

  /** Drop, reorder, or rename columns of one already-produced partition. */
  private[execution] def keep(
      part: Partition[WideRow],
      spec: Vector[(Int, String)],
  ): Partition[WideRow] =
    part.data match
      case columns: WideColumns => Partition(columns.project(spec))
      case other => Partition(other.iterator.toVector.map(row => project(row, spec)))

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
