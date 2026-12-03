package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.*
import com.ewoodbury.scarlet.core.*

/**
 * Invokes the existing [[WideGroupSpill]] / [[WideOrderSpill]] helpers from the [[WideRun]] path.
 *
 * Those helpers are still built on numbered [[WideRow]]s. This adapter decodes a bucket, calls the
 * helper, and encodes the result back to a column batch. Spill off, or an estimate at or under the
 * budget, is not used; the caller keeps the in-memory kernel. Option B stages are not required for
 * this path.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Any",
    "org.wartremover.warts.SeqApply",
    "org.wartremover.warts.Var",
  ),
)
private[execution] object WideRunSpill:

  def group(
      batches: Seq[ColumnBatch],
      fields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
      query: QueryContext,
  )(inMemory: => (Vector[ColumnField], ColumnBatch)): (Vector[ColumnField], ColumnBatch) =
    val rows = batches.iterator.map(_.length).foldLeft(0)(_ + _)
    val estimate = WideGroupSpill.retainedBytes(rows, fields.size)
    if !query.memory.shouldSpill(estimate) then query.memory.withReservation(estimate)(inMemory)
    else
      val numbered = number(batches, fields)
      val folded = WideGroupSpill.fold(
        WideColumnGroupOp(keys, measures, fields),
        numbered,
        fields,
        query.conf,
        query.metrics,
        () => (),
      )
      encode(folded, fields, keys, measures)

  def sort(
      tables: Seq[(Vector[ColumnField], ColumnBatch)],
      fields: Vector[ColumnField],
      ordinal: Int,
      descending: Boolean,
      second: Option[Int],
      secondDescending: Boolean,
      query: QueryContext,
  )(inMemory: => ColumnBatch): ColumnBatch =
    val rows = tables.iterator.map(_._2.length).foldLeft(0)(_ + _)
    val estimate = WideOrderSpill.retainedBytes(rows, fields.size)
    if !query.memory.shouldSpill(estimate) then query.memory.withReservation(estimate)(inMemory)
    else
      val parts = tables.map { (partFields, batch) =>
        Partition(WideBatch.decode(batch, partFields))
      }
      val keys =
        Vector((ordinal, descending)) ++ second.map(column => (column, secondDescending)).toVector
      WideOrderSpill.sort(
        WideColumnSortOp(keys, fields),
        parts,
        fields,
        query.conf,
        query.metrics,
      ) match
        case None => inMemory
        case Some(spilled) =>
          val rows = spilled.iterator.flatMap(_.data.iterator).toVector
          if rows.isEmpty then
            tables.headOption
              .map(_._2)
              .getOrElse(WideBatch.encode(WidePack.toColumns(Vector.empty, fields)))
          else
            WideBatch.encode(
              WidePack.toColumns(rows, rows.headOption.map(_.fields).getOrElse(fields)),
            )

  def classicMeasures(
      fields: Vector[ColumnField],
      measure: Int,
      distinct: Option[Int],
      textMin: Option[Int],
      sum2: Option[Int],
  ): Vector[Measure] =
    val body = (textMin, sum2) match
      case (Some(text), _) =>
        Vector(Measure.Min(measure), Measure.Max(measure), Measure.Min(text))
      case (_, Some(extra)) =>
        Vector(
          Measure.Sum(measure),
          Measure.Min(measure),
          Measure.Max(measure),
          Measure.Sum(extra),
        )
      case _ =>
        fields.lift(measure).map(_.kind) match
          case Some(ColumnKind.Utf8) =>
            Vector(Measure.Min(measure), Measure.Max(measure))
          case _ =>
            Vector(Measure.Sum(measure), Measure.Min(measure), Measure.Max(measure))
    body ++ distinct.toVector.map(Measure.Distinct(_))

  private def number(
      batches: Seq[ColumnBatch],
      fields: Vector[ColumnField],
  ): Array[(Long, WideRow)] =
    batches.iterator
      .flatMap(batch => WideBatch.decode(batch, fields).iterator)
      .zipWithIndex
      .map { (row, at) => (at.toLong, row) }
      .toArray

  private def encode(
      folded: Vector[(Long, WideRow)],
      inFields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
  ): (Vector[ColumnField], ColumnBatch) =
    val outFields = GroupShape
      .output(inFields, keys, measures)
      .getOrElse(folded.headOption.map(_._2.fields).getOrElse(Vector.empty[ColumnField]))
    val rows = folded.sortBy(_._1).map(_._2)
    (outFields, WideBatch.encode(WidePack.toColumns(rows, outFields)))
