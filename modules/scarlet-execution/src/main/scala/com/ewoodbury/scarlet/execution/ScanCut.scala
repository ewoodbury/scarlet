package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.NarrowPipeline.Step
import com.ewoodbury.scarlet.core.ColumnField
import com.ewoodbury.scarlet.core.internal.ColumnExpr

/**
 * The same steps over only the columns a scan reads. A plan names columns by their place in the
 * whole table, so without this each small chunk of a table with a hundred columns carries a
 * hundred, nearly all of them stand-ins.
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

  /** None when every column is read, or a step names one that is not. */
  def of(
      schema: Vector[ColumnField],
      projection: Option[Vector[String]],
      steps: Vector[Step],
  ): Option[ScanCut] =
    projection.flatMap { names =>
      val read = names.toSet
      val kept = schema.indices.filter(at => schema.lift(at).exists(f => read.contains(f.name)))
      val places = kept.zipWithIndex.toMap
      val start = ScanCut(
        kept.flatMap(schema.lift(_)).toVector,
        Vector.empty,
        shifted(places, schema.size, kept.size),
      )
      val cut = steps.foldLeft(Option(start))((now, step) => now.flatMap(add(_, step)))
      cut.filter(_ => kept.sizeIs < schema.size)
    }

  /** Columns past the table's own are computed ones, and keep their order after the read ones. */
  private def shifted(places: Map[Int, Int], before: Int, after: Int): Int => Int =
    at => if at >= before then at - before + after else places.getOrElse(at, -1)

  private def add(cut: ScanCut, step: Step): Option[ScanCut] =
    val (moved, used) = step match
      case Step.Filter(column, compare) =>
        (Step.Filter(cut.at(column), compare), Vector(column))
      case Step.Compute(expr, name) =>
        (Step.Compute(ColumnExpr.mapOperands(expr, cut.at), name), ColumnExpr.operands(expr))
      case Step.Project(spec) =>
        (Step.Project(spec.map((from, name) => (cut.at(from), name))), spec.map(_._1))
    val next = step match
      // From here on the columns are the ones it lists, in both plans.
      case Step.Project(_) => identity[Int]
      case Step.Filter(_, _) | Step.Compute(_, _) => cut.at
    Option.when(used.forall(cut.at(_) >= 0))(
      cut.copy(steps = cut.steps :+ moved, at = next),
    )
