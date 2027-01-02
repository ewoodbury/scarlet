package com.ewoodbury.scarlet.execution

import java.util.concurrent.atomic.AtomicLong

import com.ewoodbury.scarlet.columnar.internal.NarrowPipeline.Step
import com.ewoodbury.scarlet.core.internal.*
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

/**
 * Groups the right side of a left join by its join key before the join.
 *
 * `count(o)` per customer over `customer LEFT JOIN orders` needs one count per customer, not one
 * joined row per order. The right side is grouped by the join key, each left row meets at most one
 * group, and the group above adds the partial results. This holds for any keys on the left side,
 * unique or not. A left row with no match still counts as one row and adds no value.
 *
 * Used only when the right side is estimated to repeat its keys, and only for measures of right
 * columns whose partial results add up exactly: a float sum depends on its order, so it stays.
 */
private[execution] object GroupBelowJoin:

  /** The right side must hold this many rows per key. */
  private inline val MinRepeat = 3.0

  private val rewrites = new AtomicLong(0L)

  private[execution] def rewritesForTest: Long = rewrites.get()

  /** Lowers a project or a group over an operator, as [[PhysicalPlanner]] does. */
  trait Lower:
    def project(child: PhysicalOp, spec: Vector[(Expr, String)]): Option[PhysicalOp]
    def group(
        child: PhysicalOp,
        keys: Vector[Int],
        measures: Vector[Measure],
    ): Option[PhysicalOp]

  def apply(
      child: PhysicalOp,
      keys: Vector[Int],
      measures: Vector[Measure],
      lower: Lower,
  ): Option[PhysicalOp] =
    for
      (join, at) <- joined(child)
      leftFields <- WideLowering.fieldsOf(join.left)
      rightFields <- WideLowering.fieldsOf(join.right)
      childFields <- WideLowering.fieldsOf(child)
      width = leftFields.size
      groupKeys <- all(keys.map(key => at(key).filter(_ < width)))
      if keys.nonEmpty
      inner <- all(measures.map(partial(_, at, width, join.rightKey, rightFields)))
      if repeats(join)
      out <- GroupShape.output(childFields, keys, measures)
      grouped <- lower.group(join.right, Vector(join.rightKey), inner.distinct)
      made <- WideLowering.fieldsOf(grouped)
      // Key, count, then one column for each distinct partial measure. Another shape is not ours.
      if made.size == inner.distinct.size + 2
      over = join.copy(right = grouped, rightKey = 0)
      spec = finalSpec(leftFields, groupKeys, inner)
      ready <- lower.project(over, spec)
      finals = Measure.Sum(keys.size) +: inner.zipWithIndex.map((m, i) =>
        again(m, keys.size + 1 + i),
      )
      total <- lower.group(ready, keys.indices.toVector, finals)
      // The group's own row count is dropped: the first sum is the count of joined rows.
      picks = (keys.indices ++ (keys.size + 1 until keys.size + 2 + measures.size)).toVector
      named = picks.zip(out).map((from, field) => (Expr.Col(from), field.name))
      done <- lower.project(total, named)
      fields <- WideLowering.fieldsOf(done)
      if Schema.same(fields, out)
    yield
      val _ = rewrites.incrementAndGet()
      done

  /** The left join under `op`, and which of its columns each output column of `op` is. */
  private def joined(op: PhysicalOp): Option[(PhysicalOp.WideJoin, Int => Option[Int])] = op match
    case join: PhysicalOp.WideJoin if join.strategy.outer => Some((join, Some(_)))
    case PhysicalOp.WideProject(join: PhysicalOp.WideJoin, steps, _) if join.strategy.outer =>
      WideLowering.fieldsOf(join).flatMap { fields =>
        val start = Option(fields.indices.map(Option(_)).toVector)
        steps
          .foldLeft(start) {
            case (Some(known), Step.Project(spec)) =>
              Some(spec.map((from, _) => known.lift(from).flatten))
            case (Some(known), Step.Compute(_, _)) => Some(known :+ None)
            case _ => None
          }
          .map(known => (join, (at: Int) => known.lift(at).flatten))
      }
    case _ => None

  /** `measure` over the right side's own columns, when its partial results can be added again. */
  private def partial(
      measure: Measure,
      at: Int => Option[Int],
      width: Int,
      rightKey: Int,
      right: Vector[ColumnField],
  ): Option[Measure] =
    for
      joinedAt <- at(measure.source)
      if joinedAt >= width
      from = joinedAt - width
      column = if from >= rightKey then from + 1 else from
      field <- right.lift(column)
      if (measure match
        case Measure.Sum(_) => exact(field.kind)
        case Measure.Min(_) | Measure.Max(_) => !Expr.floating(field.kind)
        case Measure.Present(_) => true
        case Measure.Distinct(_) | Measure.StdDev(_, _) | Measure.Variance(_, _) |
            Measure.Pick(_, _, _) | Measure.StringAgg(_, _, _) | Measure.Quantile(_, _, _, _, _) =>
          false
      )
    yield measure.moved(_ => column)

  private def exact(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Decimal(_, _) => true
    case _ => false

  /** Adds up the partial results of `measure`, held in column `at`. */
  private def again(measure: Measure, at: Int): Measure = measure match
    case Measure.Sum(_) | Measure.Present(_) => Measure.Sum(at)
    case Measure.Min(_) => Measure.Min(at)
    case Measure.Max(_) => Measure.Max(at)
    case Measure.Distinct(_) => Measure.Distinct(at)
    case Measure.StdDev(_, sample) => Measure.StdDev(at, sample)
    case Measure.Variance(_, sample) => Measure.Variance(at, sample)
    case Measure.Pick(_, _, _) =>
      throw new IllegalArgumentException("pick is not a partial group-below-join measure")
    case Measure.StringAgg(_, _, _) =>
      throw new IllegalArgumentException("string_agg is not a partial group-below-join measure")
    case Measure.Quantile(_, _, _, _, _) =>
      throw new IllegalArgumentException("quantile is not a partial group-below-join measure")

  /** The group keys, the joined rows each left row stands for, and each partial result. */
  private def finalSpec(
      left: Vector[ColumnField],
      keys: Vector[Int],
      inner: Vector[Measure],
  ): Vector[(Expr, String)] =
    val rows = left.size
    val distinct = inner.distinct
    val kept = keys.zipWithIndex.map((key, i) => (Expr.Col(key), s"k$i"))
    val sums = inner.zipWithIndex.map { (measure, i) =>
      val column = rows + 1 + distinct.indexOf(measure)
      measure match
        case Measure.Present(_) => (orElse(column, 0L), s"m$i")
        case _ => (Expr.Col(column), s"m$i")
    }
    (kept :+ (orElse(rows, 1L), "n")) ++ sums

  /** Column `at`, or `missing` where the left row had no match. */
  private def orElse(at: Int, missing: Long): Expr =
    Expr.Call(
      ColumnExpr.Case(0, Some(1), Some(2)),
      Vector(
        Expr.Call(ColumnExpr.IsNull(0), Vector(Expr.Col(at))),
        Expr.lit(ColumnLiteral.Int64(missing)),
        Expr.Col(at),
      ),
    )

  /** True when the right side repeats its keys and the left side reads a fair share of them. */
  private def repeats(join: PhysicalOp.WideJoin): Boolean =
    val found = for
      right <- RowEstimate.of(join.right)
      left <- RowEstimate.of(join.left)
      distinct = right.column(join.rightKey).distinct
    yield right.rows >= MinRepeat * distinct && left.rows * MinRepeat >= distinct
    found.getOrElse(false)

  private def all[A](found: Vector[Option[A]]): Option[Vector[A]] =
    if found.forall(_.isDefined) then Some(found.flatten) else None
