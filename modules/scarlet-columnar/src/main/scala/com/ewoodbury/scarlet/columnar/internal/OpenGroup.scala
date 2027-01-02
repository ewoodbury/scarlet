package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.internal.Measure
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

/**
 * A group table that takes one batch at a time and is read once, at the end. It keeps no array of
 * a batch except its dictionaries, so the caller may write the next rows into the same arrays.
 *
 * The rows it gives are those of [[WideUngrouped.aggregate]] and [[WideGroup.listed]] over all of
 * the batches together.
 */
private[scarlet] final class OpenGroup private (
    keys: Vector[Int],
    plan: OpenGroup.Plan,
    table: Option[WideGroupText.ManyKeys],
):

  def add(batch: ColumnBatch): Unit = table match
    case Some(many) => many.absorb(Vector(batch), keys, plan.columns)
    case None =>
      plan.sides.lazyZip(plan.columns).foreach((side, column) => side.takeZero(batch, column))

  /** About what the table takes. */
  def bytes: Long = table.fold(0L)(_.bytes)

  /** Groups found so far. */
  def groups: Int = table.fold(1)(_.groups)

  def result: (Vector[ColumnField], ColumnBatch) =
    val batch = table match
      case Some(many) => many.emit(plan.picks)
      case None => WideGroup.laid(Vector.empty, plan.sides, Array(0), plan.picks)
    (plan.fields, batch)

private[scarlet] object OpenGroup:

  /** The output fields, one accumulator per column of `columns`, and what each measure reads. */
  private[columnar] final case class Plan(
      fields: Vector[ColumnField],
      columns: Vector[Int],
      sides: Vector[Measures],
      picks: Vector[(Int, Int)],
  )

  /**
   * A new empty table, when there is no key or a key of text and none of a decimal of more than 18
   * digits, and no distinct count.
   */
  def of(
      fields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
  ): Option[OpenGroup] =
    val counted = measures.forall {
      case Measure.Distinct(_) | Measure.StdDev(_, _) | Measure.Variance(_, _) |
          Measure.Pick(_, _, _) | Measure.StringAgg(_, _, _) | Measure.Quantile(_, _, _, _, _) =>
        false
      case _ => true
    }
    // A later batch may bring a key of more than 18 digits, which this table does not take.
    def long = keys.exists(at => fields.lift(at).exists(field => Decimal128Expr.long(field.kind)))
    def text = keys.exists(at => fields.lift(at).exists(_.kind == ColumnKind.Utf8))
    if !counted then None
    else if keys.isEmpty then
      WideUngrouped.open(fields, measures).map(new OpenGroup(keys, _, None))
    else if !text || long then None
    else
      WideGroup.open(fields, keys, measures).map { plan =>
        val kinds = keys.map(WideGroup.fieldKind(fields, _))
        new OpenGroup(keys, plan, Some(new WideGroupText.ManyKeys(plan.sides, kinds)))
      }
