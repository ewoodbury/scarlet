package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.columnar.internal.NarrowPipeline.Step
import com.ewoodbury.scarlet.core.internal.ColumnExpr
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

/**
 * A scalar count or long sum over an int-key inner join, from per-key side totals. No joined row
 * is written.
 *
 * Each side keeps, per present key, its row count, the sum of one value column, and the value
 * range. The count is the sum over keys of left count times right count. A sum of one side's value
 * multiplies that side's per-key sum by the other side's count. A sum of `left + right` or `left -
 * right` adds or subtracts both products. A pair whose value is null drops, so a side with a value
 * counts only the rows where that value is present.
 *
 * Narrow steps above the join move to the side they read: a filter or a compute of one side's
 * columns and literals. A project only renames. A moved step runs on every row of its side, not
 * only on rows that match, so the caller runs the staged join when a moved step throws. Only
 * arithmetic, compares, logic, casts, and literals move.
 *
 * Long arithmetic wraps, and so does the sum, so a long or mixed pair is exact. Two int values add
 * in int32 and then cast, which wraps per pair; that pair folds only when the two value ranges
 * cannot overflow the add. Anything else, such as an expression of both sides other than that one
 * add or subtract, is [[None]].
 */
private[execution] object JoinScalar:

  /** Steps after one side's input, its key, and the value it sums when the action reads one. */
  final case class Side(steps: Vector[Step], key: Int, value: Option[Int])

  /** Both sides. `minus` subtracts the right value; `int` is an int32 add, cast after. */
  final case class Fold(left: Side, right: Side, minus: Boolean, int: Boolean)

  private enum Origin:
    case Local(right: Boolean, at: Int)
    case Const(expr: ColumnExpr)
    case Pair(left: Int, right: Int, minus: Boolean, cast: Boolean)
    case Other

  private final case class Walk(
      origins: Vector[Origin],
      left: Vector[Step],
      leftFields: Vector[ColumnField],
      right: Vector[Step],
      rightFields: Vector[ColumnField],
  ):
    def at(i: Int): Origin = origins.lift(i).getOrElse(Origin.Other)

    def fields(right: Boolean): Vector[ColumnField] = if right then rightFields else leftFields

    def push(step: Step, right: Boolean, field: Option[ColumnField]): Walk =
      if right then copy(right = this.right :+ step, rightFields = rightFields ++ field)
      else copy(left = left :+ step, leftFields = leftFields ++ field)

    /** Appends `expr` on one side after the literals it reads; [[Origin.Other]] if it misfits. */
    def local(expr: ColumnExpr, right: Boolean): Walk =
      val (walk, moved) = ColumnExpr.operands(expr).foldLeft((this, Map.empty[Int, Int])) {
        case ((walk, moved), i) =>
          walk.at(i) match
            case Origin.Local(_, local) => (walk, moved.updated(i, local))
            case Origin.Const(lit) =>
              val at = walk.fields(right).size
              (walk.compute(lit, right), moved.updated(i, at))
            case _ => (walk, moved)
      }
      val at = walk.fields(right).size
      val next = walk.compute(ColumnExpr.mapOperands(expr, i => moved.getOrElse(i, i)), right)
      val origin = if next.fields(right).size > at then Origin.Local(right, at) else Origin.Other
      next.copy(origins = origins :+ origin)

    /** A side column's name is its ordinal, which no input column of that side can hold. */
    private def compute(expr: ColumnExpr, right: Boolean): Walk =
      val name = s"$$join${fields(right).size}"
      ColumnExpr.resultKind(expr, fields(right)) match
        case Some(kind) => push(Step.Compute(expr, name), right, Some(ColumnField(name, kind)))
        case None => this

  /**
   * How a count (`ordinal` empty) or the sum of `ordinal` after `steps` folds over the join of
   * sides with `leftFields` and `rightFields`. [[None]] when a step or the summed value misfits.
   */
  def plan(
      leftFields: Vector[ColumnField],
      rightFields: Vector[ColumnField],
      leftKey: Int,
      rightKey: Int,
      steps: Vector[Step],
      ordinal: Option[Int],
  ): Option[Fold] =
    val joined = Vector.tabulate(leftFields.size + rightFields.size - 1) { at =>
      if at < leftFields.size then Origin.Local(right = false, at)
      else
        val local = at - leftFields.size
        Origin.Local(right = true, if local >= rightKey then local + 1 else local)
    }
    val start = Option(Walk(joined, Vector.empty, leftFields, Vector.empty, rightFields))
    steps.foldLeft(start)((acc, step) => acc.flatMap(walk(_, step))).flatMap { walk =>
      def side(right: Boolean, value: Option[Int]) =
        Side(if right then walk.right else walk.left, if right then rightKey else leftKey, value)
      def summable(right: Boolean, at: Int) = walk
        .fields(right)
        .lift(at)
        .exists(field => field.kind == ColumnKind.Int32 || field.kind == ColumnKind.Int64)
      ordinal.map(walk.at) match
        case None => Some(Fold(side(false, None), side(true, None), false, false))
        case Some(Origin.Local(right, at)) if summable(right, at) =>
          Some(
            Fold(
              side(false, Option.when(!right)(at)),
              side(true, Option.when(right)(at)),
              false,
              false,
            ),
          )
        case Some(Origin.Pair(l, r, minus, cast)) if summable(false, l) && summable(true, r) =>
          val int = walk.leftFields.lift(l).exists(_.kind == ColumnKind.Int32) &&
            walk.rightFields.lift(r).exists(_.kind == ColumnKind.Int32)
          Option.when(cast || !int)(Fold(side(false, Some(l)), side(true, Some(r)), minus, int))
        case _ => None
    }

  private def walk(walk: Walk, step: Step): Option[Walk] = step match
    case Step.Project(spec) => Some(walk.copy(origins = spec.map((i, _) => walk.at(i))))
    case Step.Filter(column, compare) =>
      walk.at(column) match
        case Origin.Local(right, at) => Some(walk.push(Step.Filter(at, compare), right, None))
        case _ => None
    case Step.Compute(expr, _) =>
      val read = ColumnExpr.operands(expr).map(walk.at)
      val sides = read.collect { case Origin.Local(right, _) => right }.distinct
      val plain = read.forall {
        case Origin.Local(_, _) | Origin.Const(_) => true
        case _ => false
      }
      def add(origin: Origin) = Some(walk.copy(origins = walk.origins :+ origin))
      (expr, read) match
        case (ColumnExpr.Lit(_), _) => add(Origin.Const(expr))
        case _ if movable(expr) && plain && sides.size == 1 =>
          Some(walk.local(expr, sides.contains(true)))
        case (ColumnExpr.Add(_, _), Vector(Origin.Local(false, l), Origin.Local(true, r))) =>
          add(Origin.Pair(l, r, minus = false, cast = false))
        case (ColumnExpr.Add(_, _), Vector(Origin.Local(true, r), Origin.Local(false, l))) =>
          add(Origin.Pair(l, r, minus = false, cast = false))
        case (ColumnExpr.Sub(_, _), Vector(Origin.Local(false, l), Origin.Local(true, r))) =>
          add(Origin.Pair(l, r, minus = true, cast = false))
        case (ColumnExpr.Cast(_, ColumnKind.Int64), Vector(Origin.Pair(l, r, minus, _))) =>
          add(Origin.Pair(l, r, minus, cast = true))
        case _ => add(Origin.Other)

  private def movable(expr: ColumnExpr): Boolean = expr match
    case ColumnExpr.Add(_, _) | ColumnExpr.Sub(_, _) | ColumnExpr.Mul(_, _) |
        ColumnExpr.Div(_, _) | ColumnExpr.Compare(_, _, _) | ColumnExpr.And(_, _) |
        ColumnExpr.Or(_, _) | ColumnExpr.Not(_) | ColumnExpr.Cast(_, _) =>
      true
    case _ => false

  /** One side's per-key totals, filled from survivors of that side's steps. */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  final class Tally(valued: Boolean) extends NarrowPipeline.RowSink:
    val counts: JoinKeyCount.Table = JoinKeyCount.fresh()
    val sums: JoinKeyCount.Table = JoinKeyCount.fresh()
    var low: Long = Long.MaxValue
    var high: Long = Long.MinValue

    def add(key: Long, keyPresent: Boolean, value: Long, valuePresent: Boolean): Unit =
      if keyPresent && (valuePresent || !valued) then
        counts.addOne(key.toInt)
        if valued then
          sums.add(key.toInt, value)
          if value < low then low = value
          if value > high then high = value

    def keyColumn(column: Column, from: Int, until: Int): Unit = ()

    def merge(other: Tally): Tally =
      counts.absorb(other.counts)
      sums.absorb(other.sums)
      low = math.min(low, other.low)
      high = math.max(high, other.high)
      this

  /** Rows `[from, until)` of `batch` after `side`'s steps, into a fresh tally. */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  def tally(
      fields: Vector[ColumnField],
      batch: ColumnBatch,
      steps: Vector[Step],
      side: Side,
      from: Int,
      until: Int,
  ): Tally =
    val out = new Tally(side.value.isDefined)
    val value = side.value.getOrElse(side.key)
    if !NarrowPipeline.fold(fields, batch, steps, side.key, value, from, until, out) then
      val rows = NarrowPipeline.run(fields, batch, steps, from, until)._2
      val keys = rows.columns.lift(side.key) match
        case Some(column: Int32Column) => column
        case _ => throw new IllegalArgumentException(s"join key ${side.key} is not an int column")
      val values = rows.columns.lift(value).getOrElse(keys)
      val read: Int => Long = values match
        case column: Int32Column => row => column.values(row).toLong
        case column: Int64Column => row => column.values(row)
        case _ => throw new IllegalArgumentException(s"join sum column $value is not int or long")
      var row = 0
      while row < rows.length do
        out.add(keys.values(row).toLong, keys.isValid(row), read(row), values.isValid(row))
        row += 1
    out

  /** The folded total, or [[None]] when an int pair add could wrap. */
  def total(fold: Fold, left: Tally, right: Tally): Option[Long] =
    val empty = left.low > left.high || right.low > right.high
    val fits = !fold.int || empty || {
      val (low, high) =
        if fold.minus then (left.low - right.high, left.high - right.low)
        else (left.low + right.low, left.high + right.high)
      low >= Int.MinValue && high <= Int.MaxValue
    }
    Option.when(fits) {
      (fold.left.value, fold.right.value) match
        case (None, None) => JoinKeyCount.multiply(left.counts, right.counts)
        case _ =>
          val fromLeft =
            if fold.left.value.isDefined then JoinKeyCount.multiply(right.counts, left.sums)
            else 0L
          val fromRight =
            if fold.right.value.isDefined then left.counts.product(right.sums) else 0L
          if fold.minus then fromLeft - fromRight else fromLeft + fromRight
    }
