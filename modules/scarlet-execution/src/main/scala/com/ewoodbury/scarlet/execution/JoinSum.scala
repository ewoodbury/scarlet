package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.{ColumnBatch, Int32Column, Int64Column, JoinKeyCount}
import com.ewoodbury.scarlet.columnar.NarrowPipeline
import com.ewoodbury.scarlet.columnar.NarrowPipeline.Step
import com.ewoodbury.scarlet.core.{ColumnExpr, ColumnField, ColumnKind}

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
    case Local(right: Boolean, at: Int)
    case Const(expr: ColumnExpr)
    case Pair(left: Int, right: Int, wide: Boolean)
    case Other

  /** Side-local steps, the ordinal they leave the value at, for the left and the right side. */
  final case class Shape(
      leftSteps: Vector[Step],
      leftAt: Int,
      rightSteps: Vector[Step],
      rightAt: Int,
      wide: Boolean,
  )

  private final case class Walk(
      origins: Vector[Origin],
      left: Vector[Step],
      leftWidth: Int,
      right: Vector[Step],
      rightWidth: Int,
  ):
    def at(i: Int): Origin = origins.lift(i).getOrElse(Origin.Other)

    /** Appends `expr` on one side, after any literal operand it reads. */
    def local(expr: ColumnExpr, right: Boolean): Walk =
      val (walk, moved) = ColumnExpr.operands(expr).foldLeft((this, Map.empty[Int, Int])) {
        case ((walk, moved), i) =>
          walk.at(i) match
            case Origin.Local(_, local) => (walk, moved.updated(i, local))
            case Origin.Const(lit) =>
              val (next, local) = walk.append(lit, right)
              (next, moved.updated(i, local))
            case _ => (walk, moved)
      }
      val (next, local) =
        walk.append(ColumnExpr.mapOperands(expr, i => moved.getOrElse(i, i)), right)
      next.copy(origins = origins :+ Origin.Local(right, local))

    private def append(expr: ColumnExpr, right: Boolean): (Walk, Int) =
      val step = Step.Compute(expr, s"$$sum${left.size + this.right.size}")
      if right then (copy(right = this.right :+ step, rightWidth = rightWidth + 1), rightWidth)
      else (copy(left = left :+ step, leftWidth = leftWidth + 1), leftWidth)

  /**
   * How `ordinal` after `steps` adds one value from each side: a cast-to-long int add or a long
   * add, where each operand is a column of one side or an expression of that side's columns and
   * literals. [[None]] for a filter or any other expression.
   */
  def shape(
      steps: Vector[Step],
      ordinal: Int,
      leftWidth: Int,
      rightWidth: Int,
      rightKey: Int,
  ): Option[Shape] =
    val joined = Vector.tabulate(leftWidth + rightWidth - 1) { at =>
      if at < leftWidth then Origin.Local(right = false, at)
      else
        val local = at - leftWidth
        Origin.Local(right = true, if local >= rightKey then local + 1 else local)
    }
    val start = Option(Walk(joined, Vector.empty, leftWidth, Vector.empty, rightWidth))
    val walked = steps.foldLeft(start) { (acc, step) =>
      acc.flatMap { walk =>
        step match
          case Step.Filter(_, _) => None
          case Step.Project(spec) => Some(walk.copy(origins = spec.map((i, _) => walk.at(i))))
          case Step.Compute(expr, _) =>
            val read = ColumnExpr.operands(expr).map(walk.at)
            val sides = read.collect { case Origin.Local(right, _) => right }.distinct
            val plain = read.forall {
              case Origin.Local(_, _) | Origin.Const(_) => true
              case _ => false
            }
            def add(origin: Origin) = Some(walk.copy(origins = walk.origins :+ origin))
            (expr, read) match
              case _ if read.isEmpty => add(Origin.Const(expr))
              case _ if plain && sides.size == 1 => Some(walk.local(expr, sides.contains(true)))
              case (ColumnExpr.Add(_, _), Vector(Origin.Local(false, l), Origin.Local(true, r))) =>
                add(Origin.Pair(l, r, wide = false))
              case (ColumnExpr.Add(_, _), Vector(Origin.Local(true, r), Origin.Local(false, l))) =>
                add(Origin.Pair(l, r, wide = false))
              case (ColumnExpr.Cast(_, ColumnKind.Int64), Vector(Origin.Pair(l, r, _))) =>
                add(Origin.Pair(l, r, wide = true))
              case _ => add(Origin.Other)
      }
    }
    walked.flatMap { walk =>
      walk.at(ordinal) match
        case Origin.Pair(l, r, wide) => Some(Shape(walk.left, l, walk.right, r, wide))
        case _ => None
    }

  /** One side's totals, a table per batch on `tasks`, then merged. */
  def side(
      batches: Seq[ColumnBatch],
      fields: Vector[ColumnField],
      steps: Vector[Step],
      key: Int,
      value: Int,
      tasks: Seq[ColumnBatch] => (ColumnBatch => Side) => Seq[Side],
  ): Side =
    val parts = tasks(batches.filter(_.length > 0)) { batch =>
      one(NarrowPipeline.run(fields, batch, steps)._2, key, value)
    }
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
