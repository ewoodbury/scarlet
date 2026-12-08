package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.{ColumnBatch, Int32Column, Int64Column, JoinKeyCount}
import com.ewoodbury.scarlet.columnar.NarrowPipeline.Step
import com.ewoodbury.scarlet.core.{ColumnExpr, ColumnKind}

/**
 * Per-key totals for [[ColumnStage]]'s int-key join sum. A side is its per-key count and sum of
 * the rows whose key and value are both present, and the value range of those rows.
 */
private[execution] object JoinSum:

  final case class Side(
      counts: JoinKeyCount.Table,
      sums: JoinKeyCount.Table,
      low: Long,
      high: Long,
  )

  private enum Origin:
    case Col(at: Int)
    case Pair(left: Int, right: Int, wide: Boolean)
    case Other

  /**
   * The (left ordinal, right ordinal without the key) that `ordinal` adds after `steps`, read as a
   * cast-to-long int add or a long add of one column from each side. [[None]] for a filter or any
   * other expression.
   */
  def columns(
      steps: Vector[Step],
      ordinal: Int,
      leftWidth: Int,
      rightWidth: Int,
  ): Option[(Int, Int)] =
    val start = Option(Vector.tabulate(leftWidth + rightWidth - 1)(at => Origin.Col(at): Origin))
    val layout = steps.foldLeft(start) { (acc, step) =>
      acc.flatMap { origins =>
        def at(i: Int): Origin = origins.lift(i).getOrElse(Origin.Other)
        step match
          case Step.Filter(_, _) => None
          case Step.Project(spec) => Some(spec.map((i, _) => at(i)))
          case Step.Compute(ColumnExpr.Add(l, r), _) =>
            val pair = (at(l), at(r)) match
              case (Origin.Col(x), Origin.Col(y)) if x < leftWidth && y >= leftWidth =>
                Origin.Pair(x, y - leftWidth, wide = false)
              case (Origin.Col(y), Origin.Col(x)) if x < leftWidth && y >= leftWidth =>
                Origin.Pair(x, y - leftWidth, wide = false)
              case _ => Origin.Other
            Some(origins :+ pair)
          case Step.Compute(ColumnExpr.Cast(i, ColumnKind.Int64), _) =>
            val cast = at(i) match
              case Origin.Pair(x, y, _) => Origin.Pair(x, y, wide = true)
              case _ => Origin.Other
            Some(origins :+ cast)
          case Step.Compute(_, _) => Some(origins :+ Origin.Other)
      }
    }
    layout.flatMap(_.lift(ordinal)).collect { case Origin.Pair(x, y, true) => (x, y) }

  /** One side's totals, a table per batch on `tasks`, then merged. */
  def side(
      batches: Seq[ColumnBatch],
      key: Int,
      value: Int,
      tasks: Seq[ColumnBatch] => (ColumnBatch => Side) => Seq[Side],
  ): Side =
    val parts = tasks(batches.filter(_.length > 0))(batch => one(batch, key, value))
    Side(
      JoinKeyCount.merge(parts.map(_.counts).toVector),
      JoinKeyCount.merge(parts.map(_.sums).toVector),
      parts.iterator.map(_.low).minOption.getOrElse(Long.MaxValue),
      parts.iterator.map(_.high).maxOption.getOrElse(Long.MinValue),
    )

  /** The pair sum, or [[None]] when an int pair add could wrap. */
  def total(left: Side, right: Side, int: Boolean): Option[Long] =
    val empty = left.low > left.high || right.low > right.high
    val fits = !int || empty ||
      (left.low + right.low >= Int.MinValue && left.high + right.high <= Int.MaxValue)
    Option.when(fits) {
      JoinKeyCount.multiply(right.counts, left.sums) + JoinKeyCount.multiply(
        left.counts,
        right.sums,
      )
    }

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def one(batch: ColumnBatch, key: Int, value: Int): Side =
    val keys = batch.columns.lift(key) match
      case Some(column: Int32Column) => column
      case _ => throw new IllegalArgumentException(s"join key $key is not an int column")
    val read: Int => Long = batch.columns.lift(value) match
      case Some(column: Int32Column) => row => column.values(row).toLong
      case Some(column: Int64Column) => row => column.values(row)
      case _ => throw new IllegalArgumentException(s"join sum column $value is not int or long")
    val column = batch.columns.lift(value).getOrElse(keys)
    val counts = JoinKeyCount.fresh()
    val sums = JoinKeyCount.fresh()
    var low = Long.MaxValue
    var high = Long.MinValue
    var row = 0
    while row < batch.length do
      if keys.isValid(row) && column.isValid(row) then
        val v = read(row)
        val k = keys.values(row)
        counts.addOne(k)
        sums.add(k, v)
        low = math.min(low, v)
        high = math.max(high, v)
      row += 1
    Side(counts, sums, low, high)
