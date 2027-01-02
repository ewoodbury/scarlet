package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.Measure

/**
 * Groups rows that are in memory. When spilling is on and the group would pass the budget, it goes
 * through files with [[RowGroupSpill]].
 */
@SuppressWarnings(Array("org.wartremover.warts.IsInstanceOf"))
private[execution] object ColumnSpill:

  /** Groups some rows in memory, with the measures it is given. */
  type Fold = (Seq[ColumnBatch], Vector[Measure]) => (Vector[ColumnField], ColumnBatch)

  def group(
      batches: Seq[ColumnBatch],
      fields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
      query: QueryContext,
  )(fold: Fold): (Vector[ColumnField], ColumnBatch) =
    val rows = batches.iterator.map(_.length).foldLeft(0)(_ + _)
    val estimate = WideGroupSpill.retainedBytes(rows, fields.size)
    if !query.memory.shouldSpill(estimate) then
      query.memory.withReservation(estimate)(fold(batches, measures))
    else if keys.nonEmpty then
      val merges =
        measures.forall(measure => LocalGroup.mergeable(fields, measure) || spread(measure))
      RowGroupSpill.keyed(batches, fields, keys, merges, query)(fold(_, measures))
    else if measures.exists(isQuantile) then
      query.memory.withReservation(estimate)(fold(batches, measures))
    else if measures.exists(_.isInstanceOf[Measure.Distinct]) then
      if measures.exists(spread) then
        RowGroupSpill.spreadDistinctCounts(batches, fields, measures, query)(fold)
      else RowGroupSpill.distinctCounts(batches, fields, measures, query)(fold(batches, _))
    else if measures.exists(spread) then
      RowGroupSpill.globalSpread(batches, fields, measures, query)(fold)
    else RowGroupSpill.global(batches, fields, measures, query)(fold(_, measures))

  private def spread(measure: Measure): Boolean = measure match
    case Measure.StdDev(_, _) | Measure.Variance(_, _) => true
    case _ => false

  private def isQuantile(measure: Measure): Boolean = measure match
    case Measure.Quantile(_, _, _, _, _) => true
    case _ => false

  def classicMeasures(
      fields: Vector[ColumnField],
      measure: Int,
      distinct: Option[Int],
      textMin: Option[Int],
  ): Vector[Measure] =
    val body = textMin match
      case Some(text) =>
        Vector(Measure.Min(measure), Measure.Max(measure), Measure.Min(text))
      case None =>
        fields.lift(measure).map(_.kind) match
          case Some(ColumnKind.Utf8) =>
            Vector(Measure.Min(measure), Measure.Max(measure))
          case _ =>
            Vector(Measure.Sum(measure), Measure.Min(measure), Measure.Max(measure))
    body ++ distinct.toVector.map(Measure.Distinct(_))
