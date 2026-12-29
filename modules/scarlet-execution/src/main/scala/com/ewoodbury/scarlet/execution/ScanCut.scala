package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.NarrowPipeline.Step
import com.ewoodbury.scarlet.core.ColumnField
import com.ewoodbury.scarlet.core.internal.ColumnExpr

/**
 * The same steps over only the columns of a scan that something reads. A plan names columns by
 * their place in the whole table, so without this each small chunk of a table with a hundred
 * columns carries a hundred, nearly all of them stand-ins.
 *
 * `fields` are the read columns in table order, `steps` name them by their new places, and `at`
 * moves an ordinal of the old steps' output to the new output, or gives -1 for a column that is
 * not there.
 */
private[execution] final case class ScanCut(
    fields: Vector[ColumnField],
    steps: Vector[Step],
    at: Int => Int,
)

private[execution] object ScanCut:

  /**
   * The cut for a reader of the output columns `used`. None when the whole table is read, or a
   * step or the reader names a column the scan does not give.
   */
  def of(
      schema: Vector[ColumnField],
      projection: Option[Vector[String]],
      steps: Vector[Step],
      used: Vector[Int],
  ): Option[ScanCut] =
    val scanned = projection.fold(schema.map(_.name).toSet)(_.toSet)
    val widths = steps.scanLeft(schema.size)(widthAfter)
    val live = steps.zip(widths).scanRight(used.toSet) { case ((step, width), after) =>
      before(step, width, after)
    }
    val read = live.headOption.getOrElse(Set.empty[Int])
    val kept = schema.indices
      .filter(at => read.contains(at) && schema.lift(at).exists(f => scanned.contains(f.name)))
      .toVector
    val start = ScanCut(
      kept.flatMap(schema.lift(_)),
      Vector.empty,
      shifted(kept.zipWithIndex.toMap, schema.size, kept.size),
    )
    steps
      .zip(live.drop(1))
      .foldLeft(Option(start)) { case (now, (step, after)) => now.flatMap(add(_, step, after)) }
      .filter(cut => kept.sizeIs < schema.size && used.forall(cut.at(_) >= 0))

  /** The table's own column that output column `at` of `steps` is a copy of. */
  def source(steps: Vector[Step], width: Int, at: Int): Option[Int] =
    steps.zip(steps.scanLeft(width)(widthAfter)).foldRight(Option(at)) {
      case ((Step.Project(spec), _), now) => now.flatMap(spec.lift(_)).map(_._1)
      case ((Step.Compute(_, _), before), now) => now.filter(_ < before)
      case ((Step.Filter(_, _), _), now) => now
    }

  private def widthAfter(width: Int, step: Step): Int = step match
    case Step.Filter(_, _) => width
    case Step.Compute(_, _) => width + 1
    case Step.Project(spec) => spec.size

  /** The columns read by `step`, or behind it by a reader of `after`. */
  private def before(step: Step, width: Int, after: Set[Int]): Set[Int] = step match
    case Step.Filter(column, _) => after + column
    // A result nobody reads is still computed: it may be the one that refuses a row.
    case Step.Compute(expr, _) => (after - width) ++ ColumnExpr.operands(expr)
    case Step.Project(spec) => after.flatMap(spec.lift(_)).map(_._1)

  /** Columns past the table's own are computed ones, and keep their order after the read ones. */
  private def shifted(places: Map[Int, Int], before: Int, after: Int): Int => Int =
    at => if at >= before then at - before + after else places.getOrElse(at, -1)

  private def add(cut: ScanCut, step: Step, after: Set[Int]): Option[ScanCut] =
    val (moved, used, next) = step match
      case Step.Filter(column, compare) =>
        (Step.Filter(cut.at(column), compare), Vector(column), cut.at)
      case Step.Compute(expr, name) =>
        (
          Step.Compute(ColumnExpr.mapOperands(expr, cut.at), name),
          ColumnExpr.operands(expr),
          cut.at,
        )
      case Step.Project(spec) =>
        // From here on the columns are the ones it lists, less those that nobody reads.
        val kept = spec.indices.filter(after.contains).toVector
        val picks = kept.flatMap(spec.lift(_))
        (
          Step.Project(picks.map((from, name) => (cut.at(from), name))),
          picks.map(_._1),
          shifted(kept.zipWithIndex.toMap, spec.size, kept.size),
        )
    Option.when(used.forall(cut.at(_) >= 0))(
      cut.copy(steps = cut.steps :+ moved, at = next),
    )
