package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/** Predicate pushdown and its `explain` rendering for [[TableScanRun]]. */
private[execution] object TableScanPredicate:

  /** A readable predicate for `explain`, using only public column names and cells. */
  private[execution] def describePredicate(predicate: TablePredicate): String = predicate match
    case TablePredicate.Compare(column, op, value) =>
      s"$column ${describeOp(op)} ${describeCell(value)}"
    case TablePredicate.IsNull(column) => s"$column IS NULL"
    case TablePredicate.IsNotNull(column) => s"$column IS NOT NULL"
    case TablePredicate.And(left, right) =>
      s"${describePredicate(left)} AND ${describePredicate(right)}"
    case TablePredicate.Or(left, right) =>
      s"(${describePredicate(left)} OR ${describePredicate(right)})"
    case TablePredicate.Not(input) => s"NOT (${describePredicate(input)})"

  private def describeOp(op: TableCompareOp): String = op match
    case TableCompareOp.Gt => ">"
    case TableCompareOp.Ge => ">="
    case TableCompareOp.Lt => "<"
    case TableCompareOp.Le => "<="
    case TableCompareOp.Eq => "="
    case TableCompareOp.Ne => "<>"
    case TableCompareOp.Like => "LIKE"
    case TableCompareOp.Unlike => "NOT LIKE"

  private def describeCell(cell: Cell): String = cell match
    case Cell.Int32(value) => value.toString
    case Cell.Int64(value) => value.toString
    case Cell.Float64(value) => value.toString
    case Cell.Float32(value) => value.toString
    case Cell.Bool(value) => value.toString
    case Cell.Utf8(value) => "'" + value.replace("'", "''") + "'"
    case Cell.Date(days) => s"date($days)"
    case Cell.Timestamp(micros) => s"timestamp($micros)"
    case Cell.Time(micros) => s"time($micros)"
    case Cell.Binary(value) => s"binary(${value.length} bytes)"
    case Cell.Uuid(msb, lsb) => s"uuid(${java.util.UUID(msb, lsb)})"
    case Cell.Decimal(_, scale, value) => s"$value scale $scale"
    case Cell.Null => "NULL"

  private[execution] def pushedPredicate(
      rel: Rel,
      fields: Vector[ColumnField],
  ): Option[TablePredicate] =
    rel match
      case _: Rel.Scan => None
      case Rel.Filter(input, column, compare) =>
        val below = pushedPredicate(input, fields)
        val own =
          if pathClear(input) then
            originOf(input, column, fields.size)
              .flatMap(ordinal => convertPredicate(fields, ordinal, compare))
          else None
        (below, own) match
          case (Some(left), Some(right)) => Some(TablePredicate.And(left, right))
          case (Some(one), None) => Some(one)
          case (None, Some(one)) => Some(one)
          case (None, None) => None
      case Rel.Project(input, _, None) => pushedPredicate(input, fields)
      case Rel.Limit(input, _, _) => pushedPredicate(input, fields)
      case Rel.Sort(input, _, None) => pushedPredicate(input, fields)
      case Rel.Distinct(input) => pushedPredicate(input, fields)
      case _ => None

  /**
   * One pushed predicate per scan leaf of `rel`, in leaf order, for a `RelOp` whose sources are
   * all table scans. A filter above an inner join or a union is offered to every scan it reads
   * through, so a multi-scan query still prunes each scan; outer joins and row barriers stop the
   * trace. Each predicate is only a hint: the engine still evaluates the full residual filter.
   */
  private[execution] def pushedPredicates(
      rel: Rel,
      leafSchemas: Vector[Vector[ColumnField]],
  ): Vector[Option[TablePredicate]] =
    collect(rel, leafSchemas, 0)

  private def collect(
      rel: Rel,
      leafSchemas: Vector[Vector[ColumnField]],
      offset: Int,
  ): Vector[Option[TablePredicate]] = rel match
    case _: Rel.Scan => Vector(None)
    case _: Rel.ElemScan => Vector(None)
    case Rel.Filter(input, column, compare) =>
      val below = collect(input, leafSchemas, offset)
      origins(input, column)
        .flatMap { (leaf, ordinal) =>
          leafSchemas
            .lift(offset + leaf)
            .flatMap(fields => convertPredicate(fields, ordinal, compare))
            .map(predicate => (leaf, predicate))
        }
        .foldLeft(below) { (acc, found) =>
          val (leaf, predicate) = found
          acc.zipWithIndex.map { (entry, index) =>
            if index == leaf then
              entry match
                case Some(existing) => Some(TablePredicate.And(existing, predicate))
                case None => Some(predicate)
            else entry
          }
        }
    case Rel.Project(input, _, None) => collect(input, leafSchemas, offset)
    case Rel.Project(_, _, Some(_)) => Vector.fill(leafCount(rel))(None)
    case Rel.Sort(input, _, None) => collect(input, leafSchemas, offset)
    case Rel.Sort(_, _, Some(_)) => Vector.fill(leafCount(rel))(None)
    case Rel.Limit(input, _, _) => collect(input, leafSchemas, offset)
    case Rel.Distinct(input) => collect(input, leafSchemas, offset)
    case Rel.Join(left, right, _, _, _, _, _, _) =>
      collect(left, leafSchemas, offset) ++ collect(right, leafSchemas, offset + leafCount(left))
    case Rel.Union(left, right) =>
      collect(left, leafSchemas, offset) ++ collect(right, leafSchemas, offset + leafCount(left))
    case Rel.Intersect(left, right, _) =>
      collect(left, leafSchemas, offset) ++ collect(right, leafSchemas, offset + leafCount(left))
    case Rel.Except(left, right, _) =>
      collect(left, leafSchemas, offset) ++ collect(right, leafSchemas, offset + leafCount(left))
    case Rel.Aggregate(input, _, _, None) => collect(input, leafSchemas, offset)
    case Rel.Aggregate(_, _, _, Some(_)) => Vector.fill(leafCount(rel))(None)
    case Rel.Window(input, _, _, _, _) => collect(input, leafSchemas, offset)
    case Rel.FilterOpaque(input, _, _) => collect(input, leafSchemas, offset)

  private def leafCount(rel: Rel): Int = rel match
    case _: Rel.Scan | _: Rel.ElemScan => 1
    case Rel.Filter(input, _, _) => leafCount(input)
    case Rel.Project(input, _, _) => leafCount(input)
    case Rel.Join(left, right, _, _, _, _, _, _) => leafCount(left) + leafCount(right)
    case Rel.Union(left, right) => leafCount(left) + leafCount(right)
    case Rel.Intersect(left, right, _) => leafCount(left) + leafCount(right)
    case Rel.Except(left, right, _) => leafCount(left) + leafCount(right)
    case Rel.Aggregate(input, _, _, _) => leafCount(input)
    case Rel.Sort(input, _, _) => leafCount(input)
    case Rel.Limit(input, _, _) => leafCount(input)
    case Rel.Distinct(input) => leafCount(input)
    case Rel.Window(input, _, _, _, _) => leafCount(input)
    case Rel.FilterOpaque(input, _, _) => leafCount(input)

  /**
   * Every `(scan leaf, scan ordinal)` a column of `rel` reads, tracing through joins and unions.
   */
  private def origins(rel: Rel, ordinal: Int): Vector[(Int, Int)] = rel match
    case _: Rel.Scan => if ordinal >= 0 then Vector((0, ordinal)) else Vector.empty[(Int, Int)]
    case _: Rel.ElemScan => Vector.empty[(Int, Int)]
    case Rel.Filter(input, _, _) => origins(input, ordinal)
    case Rel.Project(input, spec, None) =>
      spec.lift(ordinal) match
        case Some((Expr.Col(source), _)) => origins(input, source)
        case _ => Vector.empty[(Int, Int)]
    case Rel.Project(_, _, Some(_)) => Vector.empty[(Int, Int)]
    case Rel.Sort(input, _, None) => origins(input, ordinal)
    case Rel.Sort(_, _, Some(_)) => Vector.empty[(Int, Int)]
    case Rel.Limit(input, _, _) => origins(input, ordinal)
    case Rel.Distinct(input) => origins(input, ordinal)
    case join: Rel.Join if !join.outer && join.place == JoinPlace.Wide =>
      (WideFields.knownRel(join.left), WideFields.knownRel(join.right)) match
        case (Some(leftFields), Some(rightFields))
            if join.rightKey.ordinal >= 0 && join.rightKey.ordinal < rightFields.size =>
          if ordinal >= 0 && ordinal < leftFields.size then origins(join.left, ordinal)
          else
            val slot = ordinal - leftFields.size
            if slot >= 0 && slot < rightFields.size - 1 then
              val scanOrdinal = if slot < join.rightKey.ordinal then slot else slot + 1
              origins(join.right, scanOrdinal).map { (leaf, scan) =>
                (leaf + leafCount(join.left), scan)
              }
            else Vector.empty[(Int, Int)]
        case _ => Vector.empty[(Int, Int)]
    case _: Rel.Join => Vector.empty[(Int, Int)]
    case Rel.Union(left, right) =>
      origins(left, ordinal) ++ origins(right, ordinal).map { (leaf, scan) =>
        (leaf + leafCount(left), scan)
      }
    case _ => Vector.empty[(Int, Int)]

  /** True when a filter's input reads the scan's columns without crossing a row barrier. */
  private def pathClear(rel: Rel): Boolean = rel match
    case _: Rel.Scan => true
    case Rel.Filter(input, _, _) => pathClear(input)
    case Rel.Project(input, _, None) => pathClear(input)
    case Rel.Sort(input, _, None) => pathClear(input)
    case Rel.Distinct(input) => pathClear(input)
    case _ => false

  /** The scan ordinal a column of `rel` reads, or `None` for a computed or barrier column. */
  private def originOf(rel: Rel, ordinal: Int, width: Int): Option[Int] = rel match
    case _: Rel.Scan => Option.when(ordinal >= 0 && ordinal < width)(ordinal)
    case Rel.Filter(input, _, _) => originOf(input, ordinal, width)
    case Rel.Project(input, spec, None) =>
      spec.lift(ordinal).flatMap { (expr, _) =>
        expr match
          case Expr.Col(source) => originOf(input, source, width)
          case _ => None
      }
    case Rel.Sort(input, _, None) => originOf(input, ordinal, width)
    case Rel.Limit(input, _, _) => originOf(input, ordinal, width)
    case Rel.Distinct(input) => originOf(input, ordinal, width)
    case _ => None

  private def convertPredicate(
      fields: Vector[ColumnField],
      ordinal: Int,
      compare: ColumnCompare,
  ): Option[TablePredicate] =
    fields.lift(ordinal).flatMap { field =>
      if !compare.allows(field.kind) then None
      else
        val op = convertOp(compare.op)
        val literal = compare.literal
        val absence = literal == ColumnLiteral.Bool(false) && compare.op == CompareOp.Ne &&
          field.kind != ColumnKind.Bool
        if absence then None
        else convertLiteral(literal).map(value => TablePredicate.Compare(field.name, op, value))
    }

  private def convertOp(op: CompareOp): TableCompareOp = op match
    case CompareOp.Gt => TableCompareOp.Gt
    case CompareOp.Ge => TableCompareOp.Ge
    case CompareOp.Lt => TableCompareOp.Lt
    case CompareOp.Le => TableCompareOp.Le
    case CompareOp.Eq => TableCompareOp.Eq
    case CompareOp.Ne => TableCompareOp.Ne
    case CompareOp.Like => TableCompareOp.Like
    case CompareOp.Unlike => TableCompareOp.Unlike

  private def convertLiteral(literal: ColumnLiteral): Option[Cell] = literal match
    case ColumnLiteral.Int32(value) => Some(Cell.Int32(value))
    case ColumnLiteral.Int64(value) => Some(Cell.Int64(value))
    case ColumnLiteral.Float64(value) => Some(Cell.Float64(value))
    case ColumnLiteral.Float32(value) => Some(Cell.Float32(value))
    case ColumnLiteral.Bool(value) => Some(Cell.Bool(value))
    case ColumnLiteral.Utf8(value) => Some(Cell.Utf8(value))
    case ColumnLiteral.Date(days) => Some(Cell.Date(days))
    case ColumnLiteral.Timestamp(micros) => Some(Cell.Timestamp(micros))
    case ColumnLiteral.Time(micros) => Some(Cell.Time(micros))
    case ColumnLiteral.Binary(value) => Some(Cell.Binary(value))
    case ColumnLiteral.Uuid(msb, lsb) => Some(Cell.Uuid(msb, lsb))
    case ColumnLiteral.Decimal(precision, scale, value) =>
      Some(Cell.Decimal(precision, scale, value))
    case _ => None
