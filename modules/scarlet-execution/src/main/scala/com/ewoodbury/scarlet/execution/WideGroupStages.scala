package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.{WideBatch, WideGroup}
import com.ewoodbury.scarlet.core.*

/**
 * Runs a wide group on already-produced child partitions, or on hash-shuffled column batches. Uses
 * [[WideGroup]] only when [[GroupShape.kernel]] says the types match that kernel; every other
 * legal shape, including a decimal measure, uses [[GroupList]] without re-executing the child. The
 * result is one [[WideColumns]] partition.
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
   * Per-shuffle-partition fold of column-batch slices. Each task sorts that slice by first-seen
   * index, folds, and records each group's first index. An empty keyed slice emits nothing; an
   * empty global slice also emits nothing, so the driver can emit one empty-global row if every
   * slice was empty.
   */
  def sliceStage(op: WideColumnGroupOp, query: QueryContext): Stage[Any, (Long, WideRow)] =
    Stage.SingleOpStage { part =>
      foldSlice(op, part, query)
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
    // Folded group rows already carry the output schema. Do not treat those fields as the
    // input schema when planning-time fields were empty.
    val inputFields = if op.fields.nonEmpty then op.fields else schema
    val out =
      if inputFields.nonEmpty then
        GroupShape.output(inputFields, op.keys, op.measures).getOrElse(Vector.empty[ColumnField])
      else groups.headOption.map(_._2.fields).getOrElse(Vector.empty[ColumnField])
    if groups.isEmpty then emit(Vector.empty, inputFields, op.keys, op.measures)
    else columnsOf(Vector.from(groups.iterator.map(_._2)), out)

  /**
   * When `tryRun` of the group misses, reuse a lowered child in the same job. Stage the whole tree
   * only when the child also misses.
   */
  def groupAfterMiss[A](
      plan: Plan[A],
      group: Plan.WideGroupOp,
      query: QueryContext,
  )(staged: => Seq[Partition[A]]): Seq[Partition[A]] =
    WideAfterMiss.one(
      plan,
      group.source,
      query,
      (parts, fields) =>
        WideGroupStages
          .group(WideColumnGroupOp(group.keys, group.measures, fields), parts, fields),
      staged,
    )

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
      query: QueryContext,
  ): Partition[(Long, WideRow)] =
    var numbered = numberedRows(part, op.fields).toArray
    numbered.sortInPlaceBy(_._1)
    if numbered.isEmpty then Partition(Vector.empty[(Long, WideRow)])
    else
      val rows = Vector.from(numbered.iterator.map(_._2))
      val fields =
        if op.fields.nonEmpty then op.fields
        else rows.headOption.map(_.fields).getOrElse(Vector.empty[ColumnField])
      Partition(
        WideGroupSpill.fold(
          op,
          numbered,
          fields,
          query.conf,
          query.metrics,
          () => { numbered = Array.empty[(Long, WideRow)] },
        ),
      )

  private[execution] def foldNumbered(
      op: WideColumnGroupOp,
      numbered: Array[(Long, WideRow)],
      fields: Vector[ColumnField],
  ): Vector[(Long, WideRow)] =
    val rows = Vector.from(numbered.iterator.map(_._2))
    val firstAt = firstIndices(numbered, op.keys)
    val outKeys = Vector.tabulate(op.keys.size)(identity)
    foldGroups(rows, fields, op.keys, op.measures).map { row =>
      val key = keyOf(row, outKeys).getOrElse {
        throw new IllegalStateException("grouped row has a null key")
      }
      val at = firstAt.getOrElse(
        key,
        throw new IllegalStateException(s"grouped row has no first-seen index for $key"),
      )
      (at, row)
    }

  private def emit(
      rows: Vector[WideRow],
      fields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
  ): Seq[Partition[WideRow]] =
    val out = GroupShape.output(fields, keys, measures).getOrElse(Vector.empty[ColumnField])
    // Empty keyed input, or an empty global group with no schema, yields an empty partition.
    // An empty global group with a typed schema still emits one row.
    if rows.isEmpty && (keys.nonEmpty || out.isEmpty) then empty(out)
    else columnsOf(foldGroups(rows, fields, keys, measures), out)

  private def foldGroups(
      rows: Vector[WideRow],
      fields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
  ): Vector[WideRow] =
    kernelGroups(rows, fields, keys, measures).getOrElse(listGroups(rows, fields, keys, measures))

  private def listGroups(
      rows: Vector[WideRow],
      fields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
  ): Vector[WideRow] =
    GroupShape.output(fields, keys, measures) match
      case Some(out) =>
        GroupList.fold(fields, keys, measures, rows.map(_.cells)).map(cells => WideRow(out, cells))
      case None =>
        GroupShape.classic(keys, measures).foreach { shape =>
          WideAggregate.checkSum(fields, shape.key, shape.measure, shape.key2, shape.sum2)
        }
        throw new IllegalArgumentException(
          s"columns $keys of ${fields.map(_.kind)} do not group",
        )

  private def kernelGroups(
      rows: Vector[WideRow],
      fields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
  ): Option[Vector[WideRow]] =
    if !WidePack.unique(fields) then None
    else
      GroupShape.kernel(fields, keys, measures).map { shape =>
        com.ewoodbury.scarlet.core.WideAggregate
          .checkSum(fields, shape.key, shape.measure, shape.key2, shape.sum2)
        val (out, batch) = WideGroup.aggregate(
          Seq(WideBatch.encode(WidePack.toColumns(rows, fields))),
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
      if WidePack.unique(schema) then Seq(Partition(WidePack.toColumns(rows, schema)))
      else Seq(Partition(rows))

  private def empty(fields: Vector[ColumnField]): Seq[Partition[WideRow]] =
    if fields.isEmpty || !WidePack.unique(fields) then Seq(Partition(Vector.empty[WideRow]))
    else Seq(Partition(WidePack.toColumns(Vector.empty, fields)))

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

  private def numberedRows(
      part: Partition[_],
      fields: Vector[ColumnField],
  ): Iterator[(Long, WideRow)] =
    WideColumnExchange.numberedRows(part, fields)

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
