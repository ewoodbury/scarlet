package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * The `stddev` and `variance` of a group by, for a table that finds the group of each row and may
 * add up other measures too. Each source column keeps a count, a running mean and the sum of the
 * squared differences for each group. A null is skipped.
 */
private[columnar] final class SpreadSides private (sources: Vector[Int]):
  private val states = new WideGroupSpread.Welford(16, sources.size)

  /** Adds the rows of `batch`, whose groups are `found`. */
  def takeFound(batch: ColumnBatch, found: Array[Int]): Unit =
    states.ensure(most(found, batch.length) + 1)
    sources.zipWithIndex.foreach { (source, at) =>
      WideGroupSpread.addColumnByGroup(batch, source, found, states, at)
    }

  /** Adds the rows of `batch` to one group of them all. */
  def takeZero(batch: ColumnBatch): Unit =
    sources.zipWithIndex.foreach { (source, at) =>
      WideGroupSpread.addColumn(batch, source, 0, states, at)
    }

  /** The values of `measure` for the first `groups` groups. */
  def column(measure: Measure, groups: Int): Column =
    states.ensure(groups)
    val at = sources.indexOf(measure.source)
    measure match
      case Measure.StdDev(_, sample) => states.column(at, groups, sample, root = true)
      case Measure.Variance(_, sample) => states.column(at, groups, sample, root = false)
      case other => throw new IllegalArgumentException(s"$other is not a spread")

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def most(found: Array[Int], rows: Int): Int =
    var top = -1
    var row = 0
    while row < rows do
      if found(row) > top then top = found(row)
      row += 1
    top

private[columnar] object SpreadSides:

  def reads(measure: Measure): Boolean = measure match
    case Measure.StdDev(_, _) | Measure.Variance(_, _) => true
    case _ => false

  /** None when a source is no number that [[WideGroupSpread]] reads. */
  def of(
      batches: Seq[ColumnBatch],
      fields: Vector[ColumnField],
      spreads: Vector[Measure],
  ): Option[SpreadSides] =
    val sources = spreads.map(_.source).distinct
    def wide(source: Int): Boolean = batches.exists { batch =>
      WideGroup.columnAt(batch, source) match
        case decimal: DecimalColumn => decimal.isWide
        case _ => false
    }
    Option.when(
      spreads.forall(WideGroupSpread.supportedMeasure(fields, _)) && !sources.exists(wide),
    )(new SpreadSides(sources))
