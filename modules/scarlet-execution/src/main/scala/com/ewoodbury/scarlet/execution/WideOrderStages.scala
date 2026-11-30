package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.{WideBatch, WideOrder}
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind, Partition, WideRow}

/**
 * Runs a gathered wide sort or limit on already-produced child partitions. Uses [[WideOrder]] for
 * the 1- and 2-key kernels the columnar path already has; more keys or a decimal key fall back to
 * the [[WideOrderRows]] comparators without re-executing the child.
 */
private[execution] object WideOrderStages:

  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  def sort(op: WideColumnSortOp, inputs: Seq[Partition[_]]): Seq[Partition[WideRow]] =
    val parts = inputs.asInstanceOf[Seq[Partition[WideRow]]]
    val rows = parts.iterator.flatMap(_.data.iterator).toVector
    rows.headOption match
      case None => Seq(Partition(Vector.empty))
      case Some(first) =>
        val fields = first.fields
        kernelSort(rows, fields, op.keys).getOrElse(WideOrderRows.sortRows(rows, op.keys, fields))

  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  def limit(op: WideColumnLimitOp, inputs: Seq[Partition[_]]): Seq[Partition[WideRow]] =
    require(op.count >= 0, "limit must not be negative")
    require(op.skip >= 0, "offset must not be negative")
    val parts = inputs.asInstanceOf[Seq[Partition[WideRow]]]
    val rows = parts.iterator.flatMap(_.data.iterator).toVector
    if rows.isEmpty then Seq(Partition(Vector.empty))
    else
      kernelLimit(rows, op.count, op.skip).getOrElse(
        WideOrderRows.limitRows(rows, op.count, op.skip),
      )

  private def kernelSort(
      rows: Vector[WideRow],
      fields: Vector[ColumnField],
      keys: Vector[(Int, Boolean)],
  ): Option[Seq[Partition[WideRow]]] =
    keys match
      case Vector((ordinal, descending)) if kernelSortable(fields, ordinal) =>
        Some(runSort(rows, fields, ordinal, descending, None, false))
      case Vector((ordinal, descending), (second, secondDescending))
          if kernelSortable(fields, ordinal) && kernelSortable(fields, second) =>
        Some(runSort(rows, fields, ordinal, descending, Some(second), secondDescending))
      case _ =>
        None

  private def kernelLimit(
      rows: Vector[WideRow],
      count: Int,
      skip: Int,
  ): Option[Seq[Partition[WideRow]]] =
    rows.headOption.map(_.fields).map { fields =>
      val batch =
        WideOrder.limit(Seq(WideBatch.encode(WideStepRows.toColumns(rows, fields))), count, skip)
      Seq(Partition(WideBatch.decode(batch, fields)))
    }

  private def runSort(
      rows: Vector[WideRow],
      fields: Vector[ColumnField],
      ordinal: Int,
      descending: Boolean,
      second: Option[Int],
      secondDescending: Boolean,
  ): Seq[Partition[WideRow]] =
    val batch = WideOrder.sort(
      Seq(WideBatch.encode(WideStepRows.toColumns(rows, fields))),
      ordinal,
      descending,
      second,
      secondDescending,
    )
    Seq(Partition(WideBatch.decode(batch, fields)))

  private def kernelSortable(fields: Vector[ColumnField], ordinal: Int): Boolean =
    fields.lift(ordinal).exists { field =>
      field.kind match
        case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float64 | ColumnKind.Utf8 => true
        case _ => false
    }
