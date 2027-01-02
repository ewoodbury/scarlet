package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.internal.{GroupShape, Measure}
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

/**
 * Ungrouped aggregates: no keys, one output row.
 *
 * One accumulator per distinct source column folds every batch at slot 0, so a list of sums over
 * one column and a list of sums over many columns each take one pass per source, not one pass per
 * measure. `COUNT(DISTINCT)` keeps a single set for the whole input instead of a per-group table.
 * Empty input still emits the one row: count zero, null measures, distinct zero.
 */
private[scarlet] object WideUngrouped:

  def aggregate(
      batches: Seq[ColumnBatch],
      fields: Vector[ColumnField],
      measures: Vector[Measure],
  ): Option[(Vector[ColumnField], ColumnBatch)] =
    val out = GroupShape.output(fields, Vector.empty, measures)
    out.flatMap(outFields => run(batches, fields, measures, outFields))

  private def run(
      batches: Seq[ColumnBatch],
      fields: Vector[ColumnField],
      measures: Vector[Measure],
      out: Vector[ColumnField],
  ): Option[(Vector[ColumnField], ColumnBatch)] =
    val distincts = measures.collect { case Measure.Distinct(at) => at }
    if distincts.exists(at =>
        fields.lift(at).exists {
          case ColumnField(_, ColumnKind.Decimal(_, _)) => true
          case _ => false
        },
      )
    then None
    else
      val body = measures.filter {
        case Measure.Distinct(_) => false
        case _ => true
      }
      val sources = body.map(_.source).distinct
      val kinds = sources.map(at => fields.lift(at).map(_.kind))
      val distinctKinds = distincts.map(at => fields.lift(at).map(_.kind))
      if !kinds.forall(_.isDefined) || !distinctKinds.forall(_.isDefined) ||
        !supported(body, fields)
      then None
      else
        val distinctCounts = distincts.zip(distinctKinds.flatten).map { (at, kind) =>
          WideDistinct.count(batches, at, kind)
        }
        val count = batches.map(_.length).sum.toLong
        val built = build(batches, body, sources, kinds.flatten, count)
        val columns = interleave(built, measures, distinctCounts)
        Some((out, new ColumnBatch(columns.map(_.logicalType), columns, 1)))

  private def supported(measures: Vector[Measure], fields: Vector[ColumnField]): Boolean =
    measures.forall { measure =>
      fields.lift(measure.source).exists { field =>
        field.kind match
          case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float32 | ColumnKind.Float64 |
              ColumnKind.Utf8 | ColumnKind.Decimal(_, _) | ColumnKind.Date | ColumnKind.Timestamp |
              ColumnKind.Time =>
            measure match
              case Measure.Sum(_) =>
                field.kind match
                  case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float32 |
                      ColumnKind.Float64 | ColumnKind.Decimal(_, _) =>
                    true
                  case _ => false
              case Measure.Min(_) | Measure.Max(_) => true
              case Measure.Present(_) => true
              case Measure.Distinct(_) | Measure.StdDev(_, _) | Measure.Variance(_, _) |
                  Measure.Pick(_, _, _) | Measure.StringAgg(_, _, _) | Measure.Quantile(_, _, _, _, _) =>
                false
          case _ => false
      }
    }

  private def build(
      batches: Seq[ColumnBatch],
      body: Vector[Measure],
      sources: Vector[Int],
      kinds: Vector[ColumnKind],
      count: Long,
  ): Vector[Column] =
    if body.isEmpty then Vector(Int64Column.of(Array(count), Validity.allValid(1), 1))
    else
      val sides = sidesOf(body, sources, kinds)
      batches.foreach { batch =>
        sides.lazyZip(sources).foreach((side, col) => side.takeZero(batch, col))
      }
      WideGroup.laid(Vector.empty, sides, Array(0), chosenOf(body, sources)).columns.toVector

  private def sidesOf(
      body: Vector[Measure],
      sources: Vector[Int],
      kinds: Vector[ColumnKind],
  ): Vector[Measures] =
    kinds.zip(sources).map { (kind, source) =>
      val side = new Measures(
        kind,
        body.exists {
          case Measure.Present(at) => at == source
          case _ => false
        },
      )
      side.restrict(
        body.exists { case Measure.Sum(at) => at == source; case _ => false },
        body.exists { case Measure.Min(at) => at == source; case _ => false },
        body.exists { case Measure.Max(at) => at == source; case _ => false },
      )
      side
    }

  private def chosenOf(body: Vector[Measure], sources: Vector[Int]): Vector[(Int, Int)] =
    body.map {
      case Measure.Sum(at) => (sources.indexOf(at), 1)
      case Measure.Min(at) => (sources.indexOf(at), 2)
      case Measure.Max(at) => (sources.indexOf(at), 3)
      case Measure.Present(at) => (sources.indexOf(at), 4)
      case Measure.Distinct(_) | Measure.StdDev(_, _) | Measure.Variance(_, _) |
          Measure.Pick(_, _, _) =>
        throw new IllegalArgumentException("distinct, spread, or pick in body")
        case Measure.StringAgg(_, _, _) =>
        throw new IllegalArgumentException("distinct, spread, or string_agg in body")
        case Measure.Quantile(_, _, _, _, _) =>
        throw new IllegalArgumentException("distinct, spread, or quantile in body")
    }

  /** The accumulators [[aggregate]] fills, for a list with no distinct count. */
  private[columnar] def open(
      fields: Vector[ColumnField],
      measures: Vector[Measure],
  ): Option[OpenGroup.Plan] =
    val sources = measures.map(_.source).distinct
    val kinds = sources.flatMap(at => fields.lift(at).map(_.kind))
    val plain = measures.nonEmpty && kinds.size == sources.size && supported(measures, fields)
    Option
      .when(plain)(GroupShape.output(fields, Vector.empty, measures))
      .flatten
      .map(out =>
        OpenGroup
          .Plan(out, sources, sidesOf(measures, sources, kinds), chosenOf(measures, sources)),
      )

  private def interleave(
      built: Vector[Column],
      measures: Vector[Measure],
      distinctCounts: Vector[Long],
  ): Vector[Column] =
    val (rest, _) = measures.foldLeft((Vector.empty[Column], (1, 0))) {
      case ((acc, (pick, distinctIndex)), measure) =>
        measure match
          case Measure.Distinct(_) =>
            val found = distinctCounts
              .lift(distinctIndex)
              .getOrElse(
                throw new IllegalArgumentException("distinct count missing"),
              )
            (
              acc :+ Int64Column.of(Array(found), Validity.allValid(1), 1),
              (pick, distinctIndex + 1),
            )
          case _ =>
            val found = built
              .lift(pick)
              .getOrElse(
                throw new IllegalArgumentException("measure column missing"),
              )
            (acc :+ found, (pick + 1, distinctIndex))
    }
    built.headOption.toVector ++ rest
