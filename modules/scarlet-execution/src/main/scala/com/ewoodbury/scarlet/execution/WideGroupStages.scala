package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.{WideBatch, WideGroup}
import com.ewoodbury.scarlet.core.*

/**
 * Runs a wide group on already-produced child partitions, or on hash-shuffled `(key, row)`
 * partitions. Uses [[WideGroup]] only when [[GroupShape.kernel]] says the types match that kernel;
 * every other legal shape, including a decimal measure, uses the [[WideGroupRows]] oracle without
 * re-executing the child. The result is one [[WideColumns]] partition.
 */
@SuppressWarnings(Array("org.wartremover.warts.Any", "org.wartremover.warts.AsInstanceOf"))
private[execution] object WideGroupStages:

  def group(
      op: WideColumnGroupOp,
      inputs: Seq[Partition[_]],
      schema: Vector[ColumnField] = Vector.empty,
  ): Seq[Partition[WideRow]] =
    val gathered = gather(inputs, schema)
    emit(gathered.rows, gathered.fields, op.keys, op.measures)

  /** Per-partition fold of already-hashed `(key, WideRow)` slices, then one partition. */
  def groupShuffled(
      op: WideColumnGroupOp,
      inputs: Seq[Partition[_]],
      schema: Vector[ColumnField] = Vector.empty,
  ): Seq[Partition[WideRow]] =
    val fields =
      if op.fields.nonEmpty then op.fields
      else if schema.nonEmpty then schema
      else
        inputs.iterator
          .flatMap(part => rowsOfKeyed(part))
          .nextOption
          .map(_.fields)
          .getOrElse(Vector.empty[ColumnField])
    val parts = inputs.iterator
      .map(part => emit(rowsOfKeyed(part).toVector, fields, op.keys, op.measures))
      .toVector
    concat(parts, fields, op.keys, op.measures)

  /**
   * Map child partitions to `(key, row)` pairs for a job-scoped keyed shuffle write. A null in any
   * group key is dropped, matching [[WideGroup]].
   */
  def toKeyed(
      inputs: Seq[Partition[_]],
      keys: Vector[Int],
  ): Seq[Partition[(Any, WideRow)]] =
    inputs.map { part =>
      val pairs = rowsOf(part.data).flatMap { row =>
        keyOf(row, keys).map(key => (key, row))
      }.toVector
      Partition(pairs)
    }

  /**
   * When `tryRun` of the group misses, reuse a lowered child in the same job. Stage the whole tree
   * only when the child also misses.
   */
  def groupAfterMiss[A](
      plan: Plan[A],
      group: Plan.WideGroupOp,
      query: QueryContext,
  )(staged: => Seq[Partition[A]]): Seq[Partition[A]] =
    ColumnarPlanner.tryRun(group.source, query) match
      case Some(parts) =>
        val fields = WideFields.known(group.source).getOrElse(Vector.empty[ColumnField])
        WideGroupStages
          .group(WideColumnGroupOp(group.keys, group.measures, fields), parts, fields)
          .asInstanceOf[Seq[Partition[A]]]
      case None =>
        if StageBuilderWide.stageable(plan) then staged
        else WideGroupRows.partitions(group).asInstanceOf[Seq[Partition[A]]]

  private final case class Gathered(rows: Vector[WideRow], fields: Vector[ColumnField])

  private def gather(inputs: Seq[Partition[_]], schema: Vector[ColumnField]): Gathered =
    val acc = inputs.foldLeft(Gathered(Vector.empty[WideRow], Vector.empty[ColumnField])) {
      (state, part) =>
        val (partRows, partFields) = part.data match
          case columns: WideColumns =>
            (columns.iterator.toVector, columns.fields)
          case other =>
            val taken = rowsOf(other).toVector
            (taken, taken.headOption.map(_.fields).getOrElse(Vector.empty[ColumnField]))
        val fields =
          if state.fields.nonEmpty then state.fields
          else if partFields.nonEmpty then partFields
          else state.fields
        Gathered(state.rows ++ partRows, fields)
    }
    Gathered(acc.rows, if acc.fields.nonEmpty then acc.fields else schema)

  private def emit(
      rows: Vector[WideRow],
      fields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
  ): Seq[Partition[WideRow]] =
    val out = GroupShape.output(fields, keys, measures).getOrElse(Vector.empty[ColumnField])
    if rows.isEmpty then empty(out)
    else
      kernelGroup(rows, fields, keys, measures)
        .getOrElse(columnsOf(WideGroupRows.foldRows(rows, fields, keys, measures), out))

  private def kernelGroup(
      rows: Vector[WideRow],
      fields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
  ): Option[Seq[Partition[WideRow]]] =
    GroupShape.kernel(fields, keys, measures).map { shape =>
      WideAggregateGate(fields, shape)
      val (out, batch) = WideGroup.aggregate(
        Seq(WideBatch.encode(WideStepRows.toColumns(rows, fields))),
        fields,
        shape.key,
        shape.measure,
        shape.key2,
        shape.distinct,
        shape.textMin,
        shape.sum2,
      )
      Seq(Partition(WideStepRows.toColumns(WideBatch.decode(batch, out), out)))
    }

  private def concat(
      parts: Vector[Seq[Partition[WideRow]]],
      fields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
  ): Seq[Partition[WideRow]] =
    val out = GroupShape.output(fields, keys, measures).getOrElse(Vector.empty[ColumnField])
    val rows = parts.iterator.flatMap(_.iterator).flatMap(part => rowsOf(part.data)).toVector
    if rows.isEmpty then empty(out)
    else
      Seq(
        Partition(
          WideStepRows.toColumns(
            rows,
            if out.nonEmpty then out else rows.headOption.map(_.fields).getOrElse(fields),
          ),
        ),
      )

  private def columnsOf(
      parts: Seq[Partition[WideRow]],
      fields: Vector[ColumnField],
  ): Seq[Partition[WideRow]] =
    val rows = parts.iterator.flatMap(part => rowsOf(part.data)).toVector
    if rows.isEmpty then empty(fields)
    else
      val schema =
        if fields.nonEmpty then fields
        else rows.headOption.map(_.fields).getOrElse(Vector.empty[ColumnField])
      Seq(Partition(WideStepRows.toColumns(rows, schema)))

  private def empty(fields: Vector[ColumnField]): Seq[Partition[WideRow]] =
    if fields.isEmpty then Seq(Partition(Vector.empty[WideRow]))
    else Seq(Partition(WideStepRows.toColumns(Vector.empty, fields)))

  private def keyOf(row: WideRow, keys: Vector[Int]): Option[Any] =
    val cells = keys.map { ordinal =>
      row.cells.lift(ordinal) match
        case Some(Cell.Null) | None => None
        case Some(cell) => Some(cellValue(cell))
    }
    if cells.exists(_.isEmpty) then None
    else
      val values = cells.collect { case Some(value) => value }
      values match
        case Vector(single) => Some(single)
        case many => Some(many)

  private def cellValue(cell: Cell): Any = cell match
    case Cell.Int32(value) => value
    case Cell.Int64(value) => value
    case Cell.Utf8(value) => value
    case other => other

  private def rowsOfKeyed(part: Partition[_]): Iterator[WideRow] =
    part.data match
      case columns: WideColumns => columns.iterator
      case other =>
        other.iterator.flatMap {
          case (_, row: WideRow) => Some(row)
          case row: WideRow => Some(row)
          case _ => None
        }

  private def rowsOf(data: Iterable[?]): Iterator[WideRow] =
    data.iterator.flatMap {
      case row: WideRow => Some(row)
      case _ => None
    }

  /** checkSum only when the kernel shape already matched; it refuses illegal second sums. */
  private def WideAggregateGate(
      fields: Vector[ColumnField],
      shape: GroupShape.Classic,
  ): Unit =
    com.ewoodbury.scarlet.core.WideAggregate
      .checkSum(fields, shape.key, shape.measure, shape.key2, shape.sum2)
