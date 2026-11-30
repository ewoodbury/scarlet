package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.{WideBatch, WideOrder}
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind, Partition, WideColumns, WideRow}

/**
 * Runs a gathered wide sort or limit on already-produced child partitions. Uses [[WideOrder]] for
 * the 1- and 2-key kernels the columnar path already has; more keys or a decimal key fall back to
 * the [[WideOrderRows]] comparators without re-executing the child. The result stays a
 * [[WideColumns]] partition so a later wide filter or project can chain.
 */
@SuppressWarnings(Array("org.wartremover.warts.Any"))
private[execution] object WideOrderStages:

  def sort(op: WideColumnSortOp, inputs: Seq[Partition[_]]): Seq[Partition[WideRow]] =
    val gathered = gather(inputs)
    if gathered.rows.isEmpty then empty(gathered.fields)
    else
      kernelSort(gathered.rows, gathered.fields, op.keys)
        .getOrElse(columnsOf(WideOrderRows.sortRows(gathered.rows, op.keys, gathered.fields)))

  def limit(op: WideColumnLimitOp, inputs: Seq[Partition[_]]): Seq[Partition[WideRow]] =
    require(op.count >= 0, "limit must not be negative")
    require(op.skip >= 0, "offset must not be negative")
    val gathered = gather(inputs)
    if gathered.rows.isEmpty then empty(gathered.fields)
    else
      kernelLimit(gathered.rows, gathered.fields, op.count, op.skip).getOrElse(
        columnsOf(WideOrderRows.limitRows(gathered.rows, op.count, op.skip)),
      )

  private final case class Gathered(rows: Vector[WideRow], fields: Vector[ColumnField])

  private def gather(inputs: Seq[Partition[_]]): Gathered =
    val fields = inputs.iterator
      .map(_.data)
      .collectFirst {
        case columns: WideColumns => columns.fields
        case other =>
          fieldsOf(other)
      }
      .getOrElse(Vector.empty[ColumnField])
    val rows = inputs.iterator.flatMap { part =>
      part.data match
        case columns: WideColumns => columns.iterator
        case other => rowsOf(other)
    }.toVector
    val schema =
      if fields.nonEmpty then fields
      else rows.headOption.map(_.fields).getOrElse(Vector.empty[ColumnField])
    Gathered(rows, schema)

  private def empty(fields: Vector[ColumnField]): Seq[Partition[WideRow]] =
    if fields.isEmpty then Seq(Partition(Vector.empty[WideRow]))
    else Seq(Partition(WideStepRows.toColumns(Vector.empty, fields)))

  private def columnsOf(parts: Seq[Partition[WideRow]]): Seq[Partition[WideRow]] =
    val rows = parts.iterator.flatMap(_.data.iterator).toVector
    rows.headOption match
      case None => Seq(Partition(Vector.empty[WideRow]))
      case Some(first) => Seq(Partition(WideStepRows.toColumns(rows, first.fields)))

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
      fields: Vector[ColumnField],
      count: Int,
      skip: Int,
  ): Option[Seq[Partition[WideRow]]] =
    val batch =
      WideOrder.limit(Seq(WideBatch.encode(WideStepRows.toColumns(rows, fields))), count, skip)
    Some(Seq(Partition(WideStepRows.toColumns(WideBatch.decode(batch, fields), fields))))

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
    Seq(Partition(WideStepRows.toColumns(WideBatch.decode(batch, fields), fields)))

  private def kernelSortable(fields: Vector[ColumnField], ordinal: Int): Boolean =
    fields.lift(ordinal).exists { field =>
      field.kind match
        case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float64 | ColumnKind.Utf8 => true
        case _ => false
    }

  private def fieldsOf(data: Iterable[?]): Vector[ColumnField] =
    rowsOf(data).nextOption.map(_.fields).getOrElse(Vector.empty[ColumnField])

  private def rowsOf(data: Iterable[?]): Iterator[WideRow] =
    data.iterator.flatMap {
      case row: WideRow => Some(row)
      case _ => None
    }
