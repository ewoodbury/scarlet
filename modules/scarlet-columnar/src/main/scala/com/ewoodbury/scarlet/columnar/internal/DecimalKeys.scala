package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.internal.Measure
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

/**
 * Group keys and distinct counts over decimal columns that have values of more than 18 digits.
 *
 * The group tables hash a decimal key as one long. When any batch has a longer value in such a
 * column, a copy of the column as a UUID, whose two longs are the halves of the value, is added to
 * every batch and takes its place as the key. The groups come back with the decimal in place. A
 * value has one 128-bit form at one scale, so equal keys stay equal.
 */
private[columnar] final class DecimalKeys private (
    val batches: Seq[ColumnBatch],
    val fields: Vector[ColumnField],
    swapped: Map[Int, Int],
):

  /** The ordinal to group on for `ordinal`. */
  def at(ordinal: Int): Int = swapped.getOrElse(ordinal, ordinal)

  def measures(list: Vector[Measure]): Vector[Measure] = list.map {
    case Measure.Distinct(source) => Measure.Distinct(at(source))
    case other => other
  }

  /** `grouped`, whose first columns are `keys`, with the decimal keys in place. */
  def restored(
      keys: Vector[Int],
      grouped: (Vector[ColumnField], ColumnBatch),
  ): (Vector[ColumnField], ColumnBatch) =
    val (out, batch) = grouped
    val decimal = keys.zipWithIndex.collect {
      case (key, position) if swapped.contains(key) =>
        position -> WideGroup.fieldKind(fields, key)
    }.toMap
    val columns = batch.columns.zipWithIndex.map { (column, position) =>
      (decimal.get(position), column) match
        case (Some(ColumnKind.Decimal(precision, scale)), halves: UuidColumn) =>
          Decimal128.column(
            precision,
            scale,
            halves.msbs.clone(),
            halves.lssbs.clone(),
            halves.validity,
            halves.length,
          )
        case _ => column
    }
    val typed = out.zipWithIndex.map { (field, position) =>
      decimal.get(position).fold(field)(kind => field.copy(kind = kind))
    }
    (typed, new ColumnBatch(columns.map(_.logicalType), columns, batch.length))

private[columnar] object DecimalKeys:

  /** The columns whose distinct values `measures` count. */
  def counted(measures: Vector[Measure]): Vector[Int] =
    measures.collect { case Measure.Distinct(source) => source }

  /** None when no batch has a value of more than 18 digits in the columns `ordinals`. */
  def of(
      batches: Seq[ColumnBatch],
      fields: Vector[ColumnField],
      ordinals: Vector[Int],
  ): Option[DecimalKeys] =
    val found = ordinals.distinct.filter(at =>
      fields.lift(at).exists(field => Decimal128Expr.long(field.kind)) &&
        batches.exists(batch => batch.columns.lift(at).exists(Decimal128.isWide)),
    )
    Option.when(found.nonEmpty) {
      val wider = batches.map { batch =>
        val halves = found.map(at => ColumnHash.decimalAt(batch, at)).map { decimal =>
          UuidColumn.of(
            Decimal128.highsOf(decimal),
            decimal.lows,
            decimal.validity,
            decimal.length,
          )
        }
        val columns = batch.columns ++ halves
        new ColumnBatch(columns.map(_.logicalType), columns, batch.length)
      }
      val added = found.flatMap(at => fields.lift(at)).map(_.copy(kind = ColumnKind.Uuid))
      new DecimalKeys(wider, fields ++ added, found.zip(Iterator.from(fields.size)).toMap)
    }
