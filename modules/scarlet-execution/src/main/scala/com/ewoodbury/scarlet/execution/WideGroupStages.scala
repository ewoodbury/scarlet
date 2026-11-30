package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.{WideBatch, WideGroup}
import com.ewoodbury.scarlet.core.*

/**
 * Runs a wide group on already-produced child partitions, or on hash-shuffled `(key, row)` slices.
 * Uses [[WideGroup]] only when [[GroupShape.kernel]] says the types match that kernel; every other
 * legal shape, including a decimal measure, uses the [[WideGroupRows]] oracle without re-executing
 * the child. The result is one [[WideColumns]] partition.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Any",
    "org.wartremover.warts.AsInstanceOf",
    "org.wartremover.warts.Var",
  ),
)
private[execution] object WideGroupStages:

  def group(
      op: WideColumnGroupOp,
      inputs: Seq[Partition[_]],
      schema: Vector[ColumnField] = Vector.empty,
  ): Seq[Partition[WideRow]] =
    val gathered = gather(inputs, schema)
    emit(gathered.rows, gathered.fields, op.keys, op.measures)

  /**
   * Per-shuffle-partition fold of `(key, (index, row))` slices. Each task sorts that slice by
   * first-seen index, folds, and records each group's first index. An empty keyed slice emits
   * nothing; an empty global slice also emits nothing, so the driver can emit one empty-global row
   * if every slice was empty.
   */
  def sliceStage(op: WideColumnGroupOp): Stage[Any, (Long, WideRow)] =
    Stage.SingleOpStage { part =>
      foldSlice(op, part)
    }

  /**
   * Concatenate per-partition groups and sort by first-seen index (O(G log G)). A key hashes to
   * one partition, so that order matches the hit path. An all-empty global group emits one row.
   */
  def mergeSlices(
      op: WideColumnGroupOp,
      inputs: Seq[Partition[_]],
      schema: Vector[ColumnField] = Vector.empty,
  ): Seq[Partition[WideRow]] =
    val groups = inputs.iterator.flatMap(part => numberedGroups(part)).toArray
    groups.sortInPlaceBy(_._1)
    val fields =
      if op.fields.nonEmpty then op.fields
      else if schema.nonEmpty then schema
      else groups.headOption.map(_._2.fields).getOrElse(Vector.empty[ColumnField])
    if groups.isEmpty then emit(Vector.empty, fields, op.keys, op.measures)
    else
      columnsOf(
        Vector.from(groups.iterator.map(_._2)),
        GroupShape.output(fields, op.keys, op.measures).getOrElse(Vector.empty[ColumnField]),
      )

  /**
   * Map child partitions to `(key, (index, row))` pairs for a job-scoped keyed shuffle write. A
   * null in any group key is dropped, matching [[WideGroup]]. An empty key list is one group.
   * Indices are `Long` encounter positions in input-partition order.
   */
  def toKeyed(
      inputs: Seq[Partition[_]],
      keys: Vector[Int],
  ): Seq[Partition[(Any, Any)]] =
    var at = 0L
    inputs.map { part =>
      val pairs = rowsOf(part.data).flatMap { row =>
        keyOf(row, keys).map { key =>
          val pair: (Any, Any) = (key, (at, row))
          at += 1L
          pair
        }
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
    /* tryRun hits when the group missed but the child still lowers (columnar on, lowerable scan or
     * filter). */
    if ColumnarPlanner.lower(group.source, query).isDefined then
      ColumnarPlanner.tryRun(group.source, query) match
        case Some(parts) =>
          val fields = WideFields.known(group.source).getOrElse(Vector.empty[ColumnField])
          WideGroupStages
            .group(WideColumnGroupOp(group.keys, group.measures, fields), parts, fields)
            .asInstanceOf[Seq[Partition[A]]]
        case None =>
          fallbackAfterMiss(plan, group, staged)
    else fallbackAfterMiss(plan, group, staged)

  private def fallbackAfterMiss[A](
      plan: Plan[A],
      group: Plan.WideGroupOp,
      staged: => Seq[Partition[A]],
  ): Seq[Partition[A]] =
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

  private def foldSlice(
      op: WideColumnGroupOp,
      part: Partition[Any],
  ): Partition[(Long, WideRow)] =
    val numbered = numberedRows(part).toArray
    numbered.sortInPlaceBy(_._1)
    if numbered.isEmpty then Partition(Vector.empty[(Long, WideRow)])
    else
      val rows = Vector.from(numbered.iterator.map(_._2))
      val fields =
        if op.fields.nonEmpty then op.fields
        else rows.headOption.map(_.fields).getOrElse(Vector.empty[ColumnField])
      val firstAt = firstIndices(numbered, op.keys)
      val outKeys = Vector.tabulate(op.keys.size)(identity)
      val groups = foldGroups(rows, fields, op.keys, op.measures).map { row =>
        val key = keyOf(row, outKeys).getOrElse {
          throw new IllegalStateException("grouped row has a null key")
        }
        val at = firstAt.getOrElse(
          key,
          throw new IllegalStateException(s"grouped row has no first-seen index for $key"),
        )
        (at, row)
      }
      Partition(groups)

  private def emit(
      rows: Vector[WideRow],
      fields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
  ): Seq[Partition[WideRow]] =
    val out = GroupShape.output(fields, keys, measures).getOrElse(Vector.empty[ColumnField])
    if rows.isEmpty && keys.nonEmpty then empty(out)
    else columnsOf(foldGroups(rows, fields, keys, measures), out)

  private def foldGroups(
      rows: Vector[WideRow],
      fields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
  ): Vector[WideRow] =
    kernelGroups(rows, fields, keys, measures).getOrElse(
      WideGroupRows
        .foldRows(rows, fields, keys, measures)
        .iterator
        .flatMap(part => rowsOf(part.data))
        .toVector,
    )

  private def kernelGroups(
      rows: Vector[WideRow],
      fields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
  ): Option[Vector[WideRow]] =
    GroupShape.kernel(fields, keys, measures).map { shape =>
      com.ewoodbury.scarlet.core.WideAggregate
        .checkSum(fields, shape.key, shape.measure, shape.key2, shape.sum2)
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
      WideBatch.decode(batch, out)
    }

  private def columnsOf(
      rows: Vector[WideRow],
      fields: Vector[ColumnField],
  ): Seq[Partition[WideRow]] =
    if rows.isEmpty then empty(fields)
    else
      val schema =
        if fields.nonEmpty then fields
        else rows.headOption.map(_.fields).getOrElse(Vector.empty[ColumnField])
      Seq(Partition(WideStepRows.toColumns(rows, schema)))

  private def empty(fields: Vector[ColumnField]): Seq[Partition[WideRow]] =
    if fields.isEmpty then Seq(Partition(Vector.empty[WideRow]))
    else Seq(Partition(WideStepRows.toColumns(Vector.empty, fields)))

  private def firstIndices(rows: Array[(Long, WideRow)], keys: Vector[Int]): Map[Any, Long] =
    rows.foldLeft(Map.empty[Any, Long]) { (seen, numbered) =>
      keyOf(numbered._2, keys) match
        case Some(key) if !seen.contains(key) => seen.updated(key, numbered._1)
        case _ => seen
    }

  private def keyOf(row: WideRow, keys: Vector[Int]): Option[Any] =
    if keys.isEmpty then Some(())
    else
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

  private def numberedRows(part: Partition[_]): Iterator[(Long, WideRow)] =
    part.data.iterator.map {
      case (_, (index: Long, row: WideRow)) => (index, row)
      case other =>
        throw new IllegalStateException(
          s"expected (key, (Long, WideRow)), found ${other.getClass.getName}",
        )
    }

  private def numberedGroups(part: Partition[_]): Iterator[(Long, WideRow)] =
    part.data.iterator.map {
      case (index: Long, row: WideRow) => (index, row)
      case other =>
        throw new IllegalStateException(
          s"expected (Long, WideRow), found ${other.getClass.getName}",
        )
    }

  private def rowsOf(data: Iterable[?]): Iterator[WideRow] =
    data.iterator.flatMap {
      case row: WideRow => Some(row)
      case _ => None
    }
