package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.NarrowPipeline.Step
import com.ewoodbury.scarlet.core.internal.{GroupShape, Measure}
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

/**
 * Runs one `count(distinct x)` as two groups. The first groups by the keys and `x`, and folds the
 * other measures. The second groups by the keys, counts the present values of `x`, and merges the
 * rest. Both use the ordinary group, so they run in the scan, on every worker, and can spill,
 * where a set for each key does none of that.
 */
private[execution] object DistinctGroup:

  /** The two groups and a projection to the one-group output, or None when they do not apply. */
  def lower(
      child: PhysicalOp,
      fields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
  ): Option[PhysicalOp] =
    val distinct = measures.collect { case Measure.Distinct(source) => source }
    for
      value <- distinct.headOption
      if distinct.sizeIs == 1 && keys.nonEmpty && keys.distinct.sizeIs == keys.size
      if !keys.contains(value) && (keys :+ value).forall(groups(fields, _))
      if measures.forall(merges(fields, _))
      wanted <- GroupShape.output(fields, keys, measures)
      inner = keys :+ value
      carried = measures.filterNot(fromKeys(inner, _)).distinct
      innerFields <- GroupShape.output(fields, inner, carried)
      outer = outerMeasures(inner, carried, measures)
      outerKeys = keys.indices.toVector
      outerFields <- GroupShape.output(innerFields, outerKeys, outer)
      // The second group's own row count sits after the keys. The first group's count, summed, is
      // the one the caller asked for.
      picked = outerKeys ++ (keys.size + 1 until outerFields.size)
      if picked.flatMap(at => outerFields.lift(at).map(_.kind)) == wanted.map(_.kind)
      first <- ColumnLower.lowerGroup(child, fields, inner, carried)
      second <- ColumnLower.lowerGroup(first, innerFields, outerKeys, outer)
    yield PhysicalOp.WideProject(
      second,
      Vector(Step.Project(picked.zip(wanted.map(_.name)))),
      wanted,
    )

  /** The summed row count, then each measure over the columns of the first group. */
  private def outerMeasures(
      inner: Vector[Int],
      carried: Vector[Measure],
      measures: Vector[Measure],
  ): Vector[Measure] =
    val count = inner.size
    def at(measure: Measure): Int = count + 1 + carried.indexOf(measure)
    Measure.Sum(count) +: measures.map {
      case Measure.Distinct(_) => Measure.Present(count - 1)
      case Measure.Min(source) if inner.contains(source) => Measure.Min(inner.indexOf(source))
      case Measure.Max(source) if inner.contains(source) => Measure.Max(inner.indexOf(source))
      case measure @ Measure.Min(_) => Measure.Min(at(measure))
      case measure @ Measure.Max(_) => Measure.Max(at(measure))
      case measure @ (Measure.Sum(_) | Measure.Present(_)) => Measure.Sum(at(measure))
      case measure @ (Measure.StdDev(_, _) | Measure.Variance(_, _)) => measure
      case measure @ Measure.Pick(_, _, _) => measure
      case measure @ Measure.StringAgg(_, _, _) => measure
      case measure @ Measure.Quantile(_, _, _, _, _) => measure
    }

  /** Measures the second group can take from the first group's keys alone. */
  private def fromKeys(inner: Vector[Int], measure: Measure): Boolean = measure match
    case Measure.Distinct(_) => true
    case Measure.Min(source) => inner.contains(source)
    case Measure.Max(source) => inner.contains(source)
    case Measure.Sum(_) | Measure.Present(_) | Measure.StdDev(_, _) | Measure.Variance(_, _) |
        Measure.Pick(_, _, _) | Measure.StringAgg(_, _, _) | Measure.Quantile(_, _, _, _, _) =>
      false

  /** Kinds whose group key is equal exactly when the distinct count calls the values equal. */
  private def groups(fields: Vector[ColumnField], at: Int): Boolean =
    fields.lift(at).map(_.kind).exists {
      case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Utf8 | ColumnKind.Date |
          ColumnKind.Timestamp =>
        true
      case _ => false
    }

  private def merges(fields: Vector[ColumnField], measure: Measure): Boolean = measure match
    case Measure.Distinct(_) => true
    case Measure.StdDev(_, _) | Measure.Variance(_, _) | Measure.Pick(_, _, _) => false
    case Measure.StdDev(_, _) | Measure.Variance(_, _) | Measure.StringAgg(_, _, _) => false
    case Measure.StdDev(_, _) | Measure.Variance(_, _) | Measure.Quantile(_, _, _, _, _) => false
    case other => LocalGroup.mergeable(fields, other)
