package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/** Projection, limit, and column-need planning for [[TableScanRun]]. */
private[execution] object TableScanProjection:

  private[execution] def checkedProjection(
      schema: Vector[ColumnField],
      projection: Option[Vector[String]],
  ): Option[Vector[String]] =
    projection match
      case None => None
      case Some(names) if names.isEmpty =>
        throw ScarletFailure.user("projection must name a column")
      case Some(names) if names.distinct.size != names.size =>
        throw ScarletFailure.user("projection names must be unique")
      case Some(names) =>
        names.foreach { name =>
          if !schema.exists(_.name == name) then
            throw ScarletFailure.user(s"column $name is not in the table")
        }
        if names.size == schema.size then None else Some(names)

  private[execution] def pushedLimit(rel: Rel, takeRows: Option[Int]): Option[Long] =
    val fromPlan = limitOf(rel)
    val fromTake = if prefix(rel) then takeRows.map(_.toLong) else None
    (fromPlan, fromTake) match
      case (Some(planLimit), Some(take)) => Some(math.min(planLimit, take))
      case (Some(planLimit), None) => Some(planLimit)
      case (None, Some(take)) => Some(take)
      case (None, None) => None

  /** Rows a limit may ask of the scan when nothing between them drops or reorders rows. */
  private def limitOf(rel: Rel): Option[Long] = rel match
    case Rel.Limit(input, count, skip) if prefix(input) =>
      val here = skip.toLong + count.toLong
      limitOf(input).map(inner => math.min(inner, here)).orElse(Some(here))
    case Rel.Project(input, _, None) => limitOf(input)
    case _ => None

  private def prefix(rel: Rel): Boolean = rel match
    case _: Rel.Scan => true
    case Rel.Project(input, _, None) => prefix(input)
    case Rel.Limit(input, _, _) => prefix(input)
    case _ => false

  private[execution] def sourceNeeds(
      rel: Rel,
      sources: Vector[Plan[?]],
      output: Option[Set[Int]],
  ): Vector[Option[Set[Int]]] =
    val leaves = columnsNeededLeaves(rel, output)
    if leaves.size == sources.size then leaves else Vector.fill(sources.size)(None)

  private def columnsNeededLeaves(
      rel: Rel,
      output: Option[Set[Int]],
  ): Vector[Option[Set[Int]]] = rel match
    case _: Rel.Scan => Vector(output)
    case _: Rel.ElemScan => Vector(None)
    case Rel.Project(input, spec, None) =>
      val next = output match
        case None => Some(spec.flatMap((expr, _) => Expr.columns(expr)).toSet)
        case Some(ordinals) =>
          if ordinals.exists(ordinal => ordinal < 0 || ordinal >= spec.size) then None
          else
            Some(
              ordinals.flatMap { ordinal =>
                spec.lift(ordinal).toList.flatMap((expr, _) => Expr.columns(expr))
              },
            )
      columnsNeededLeaves(input, next)
    case Rel.Project(input, _, Some(_)) =>
      allLeaves(rel)
    case Rel.Filter(input, column, _) =>
      columnsNeededLeaves(input, output.map(_ + column))
    case Rel.FilterOpaque(_, _, _) =>
      allLeaves(rel)
    case Rel.Aggregate(input, keys, measures, None) =>
      val used = (keys ++ measures.flatMap(_.columns)).toSet
      columnsNeededLeaves(input, Some(used))
    case Rel.Aggregate(_, _, _, Some(_)) =>
      allLeaves(rel)
    case Rel.Sort(input, keys, None) =>
      columnsNeededLeaves(input, output.map(_ ++ keys.map(_.ordinal)))
    case Rel.Sort(_, _, Some(_)) =>
      allLeaves(rel)
    case Rel.Limit(input, _, _) =>
      columnsNeededLeaves(input, output)
    case Rel.Distinct(input) =>
      // Distinctness uses every output column, so a parent that keeps one of them still reads
      // the whole distinct input. No output set lets a projection under the distinct name only
      // the columns that projection reads.
      columnsNeededLeaves(input, None)
    case Rel.Union(left, right) =>
      columnsNeededLeaves(left, output) ++ columnsNeededLeaves(right, output)
    case Rel.Intersect(left, right, _) =>
      allLeaves(left) ++ allLeaves(right)
    case Rel.Except(left, right, _) =>
      allLeaves(left) ++ allLeaves(right)
    case Rel.Window(input, partitions, keys, calls, _) =>
      val width = widthOf(input)
      width match
        case None => allLeaves(rel)
        case Some(inputWidth) =>
          val total = inputWidth + calls.size
          val needed = output match
            case None => None
            case Some(ordinals) if ordinals.exists(ordinal => ordinal < 0 || ordinal >= total) =>
              None
            case Some(ordinals) =>
              val direct = ordinals.filter(_ < inputWidth)
              val callColumns = calls.flatMap(call => windowColumns(call.fn)).toSet
              Some(direct ++ callColumns ++ partitions ++ keys.map(_.ordinal))
          columnsNeededLeaves(input, needed)
    case Rel.Unnest(input, column, keep, _) =>
      val kept = output.fold(keep.toSet)(_.flatMap(keep.lift(_)))
      columnsNeededLeaves(input, Some(kept + column))
    case join: Rel.Join =>
      joinColumns(join, output)
    case _ => allLeaves(rel)

  private def joinColumns(
      join: Rel.Join,
      output: Option[Set[Int]],
  ): Vector[Option[Set[Int]]] =
    val Rel.Join(left, right, leftKey, rightKey, _, _, place, _) = join
    if place != JoinPlace.Wide then allLeaves(join)
    else
      (widthOf(left), widthOf(right)) match
        case (Some(leftWidth), Some(rightWidth)) =>
          output match
            case None =>
              columnsNeededLeaves(left, None) ++ columnsNeededLeaves(right, None)
            case Some(ordinals)
                if ordinals
                  .exists(ordinal => ordinal < 0 || ordinal >= leftWidth + rightWidth - 1) =>
              allLeaves(join)
            case Some(ordinals) =>
              val leftNeeded = ordinals.filter(_ < leftWidth) + leftKey.ordinal ++ leftKey.more
              val rightNeeded = ordinals.flatMap { ordinal =>
                if ordinal < leftWidth then None
                else
                  val slot = ordinal - leftWidth
                  if slot >= 0 && slot < rightWidth - 1 then
                    Some(if slot < rightKey.ordinal then slot else slot + 1)
                  else None
              } + rightKey.ordinal ++ rightKey.more
              columnsNeededLeaves(left, Some(leftNeeded)) ++
                columnsNeededLeaves(right, Some(rightNeeded))
        case _ => allLeaves(join)

  private def allLeaves(rel: Rel): Vector[Option[Set[Int]]] =
    Vector.fill(scanCount(rel))(None)

  private def widthOf(rel: Rel): Option[Int] =
    WideFields.knownRel(rel).map(_.size)

  private def windowColumns(fn: WindowFn): Set[Int] =
    val column = fn match
      case WindowFn.Sum(source) => Some(source)
      case WindowFn.Min(source) => Some(source)
      case WindowFn.Max(source) => Some(source)
      case WindowFn.Count(source) => Some(source)
      case WindowFn.Avg(source) => Some(source)
      case WindowFn.Lag(source, _, _, _) => Some(source)
      case WindowFn.Lead(source, _, _, _) => Some(source)
      case WindowFn.FirstValue(source, _) => Some(source)
      case WindowFn.LastValue(source, _) => Some(source)
      case WindowFn.NthValue(source, _, _) => Some(source)
      case WindowFn.RowNumber | WindowFn.Rank | WindowFn.DenseRank | WindowFn.PercentRank |
          WindowFn.CumeDist | WindowFn.Ntile(_) | WindowFn.CountStar =>
        None
    column.toSet

  private[execution] def projectionFor(
      schema: Vector[ColumnField],
      needed: Option[Set[Int]],
  ): Option[Vector[String]] =
    needed match
      case None => None
      case Some(ordinals) =>
        if ordinals.exists(ordinal => ordinal < 0 || ordinal >= schema.size) then None
        else if ordinals.isEmpty then narrowest(schema)
        else if ordinals.size >= schema.size then None
        else
          Some(
            schema.zipWithIndex.collect {
              case (field, ordinal) if ordinals.contains(ordinal) => field.name
            },
          )

  private def narrowest(schema: Vector[ColumnField]): Option[Vector[String]] =
    schema.headOption.map { first =>
      val best = schema.drop(1).foldLeft(first) { (found, field) =>
        if widthRank(field.kind) < widthRank(found.kind) then field else found
      }
      Vector(best.name)
    }

  private def widthRank(kind: ColumnKind): Int = kind match
    // Last, so that a scan which only counts rows never picks it.
    case ColumnKind.Unsupported(_) | _: ColumnKind.Nested => 4
    case ColumnKind.Bool => 0
    case ColumnKind.Int32 | ColumnKind.Date | ColumnKind.Float32 => 1
    case ColumnKind.Int64 | ColumnKind.Timestamp | ColumnKind.Time | ColumnKind.Float64 |
        ColumnKind.Decimal(_, _) =>
      2
    case ColumnKind.Utf8 | ColumnKind.Binary | ColumnKind.Uuid => 3

  /** The single input of a one-child node, when `rel` has one. */
  private def singleInput(rel: Rel): Option[Rel] = rel match
    case Rel.Filter(input, _, _) => Some(input)
    case Rel.FilterOpaque(input, _, _) => Some(input)
    case Rel.Project(input, _, _) => Some(input)
    case Rel.Aggregate(input, _, _, _) => Some(input)
    case Rel.Sort(input, _, _) => Some(input)
    case Rel.Limit(input, _, _) => Some(input)
    case Rel.Distinct(input) => Some(input)
    case Rel.Window(input, _, _, _, _) => Some(input)
    case Rel.Unnest(input, _, _, _) => Some(input)
    case _ => None

  private[execution] def scanCount(rel: Rel): Int = rel match
    case _: Rel.Scan | _: Rel.ElemScan => 1
    case Rel.Join(left, right, _, _, _, _, _, _) => scanCount(left) + scanCount(right)
    case Rel.Union(left, right) => scanCount(left) + scanCount(right)
    case Rel.Intersect(left, right, _) => scanCount(left) + scanCount(right)
    case Rel.Except(left, right, _) => scanCount(left) + scanCount(right)
    case _ => singleInput(rel).map(scanCount).getOrElse(0)
