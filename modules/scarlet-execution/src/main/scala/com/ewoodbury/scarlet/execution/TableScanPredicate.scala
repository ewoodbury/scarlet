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

  /**
   * The predicate pushable into leaf `leaf` (counted over `Rel.Scan` leaves in tree order). Binary
   * nodes descend to the side holding the leaf; a filter above a binary node can only contribute
   * through its input, since `pathClear` is false across the node.
   */
  private[execution] def pushedPredicate(
      rel: Rel,
      leaf: Int,
      fields: Vector[ColumnField],
  ): Option[TablePredicate] =
    rel match
      case _: Rel.Scan => None
      case Rel.Filter(input, column, compare) =>
        val below = pushedPredicate(input, leaf, fields)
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
      case Rel.Project(input, _, None) => pushedPredicate(input, leaf, fields)
      case Rel.Limit(input, _, _) => pushedPredicate(input, leaf, fields)
      case Rel.Sort(input, _, None) => pushedPredicate(input, leaf, fields)
      case Rel.Distinct(input) => pushedPredicate(input, leaf, fields)
      // A filter below an aggregate or a window already constrains its input subtree, so
      // descending finds it; `pathClear` stays false across these, so a filter above them is
      // never pushed through.
      case Rel.Aggregate(input, _, _, _) => pushedPredicate(input, leaf, fields)
      case Rel.Window(input, _, _, _, _) => pushedPredicate(input, leaf, fields)
      case Rel.Join(left, right, _, _, _, _, _, _) =>
        if leaf < TableScanProjection.scanCount(left) then pushedPredicate(left, leaf, fields)
        else pushedPredicate(right, leaf - TableScanProjection.scanCount(left), fields)
      case Rel.Union(left, right) =>
        if leaf < TableScanProjection.scanCount(left) then pushedPredicate(left, leaf, fields)
        else pushedPredicate(right, leaf - TableScanProjection.scanCount(left), fields)
      case Rel.Intersect(left, right, _) =>
        if leaf < TableScanProjection.scanCount(left) then pushedPredicate(left, leaf, fields)
        else pushedPredicate(right, leaf - TableScanProjection.scanCount(left), fields)
      case Rel.Except(left, right, _) =>
        if leaf < TableScanProjection.scanCount(left) then pushedPredicate(left, leaf, fields)
        else pushedPredicate(right, leaf - TableScanProjection.scanCount(left), fields)
      case _ => None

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
        // A `NOT LIKE` pattern with a leading `%` is a substring test that passes almost every
        // row and cannot prune row groups or dictionaries by bounds, so evaluating it inside the
        // scan costs more than the vectorized post-scan filter. Prefix and suffix patterns can
        // still prune, so only the leading-wildcard form is gated.
        val unprunableNotLike = compare.op == CompareOp.Unlike && (literal match
          case ColumnLiteral.Utf8(pattern) => pattern.startsWith("%")
          case _ => false)
        if absence || unprunableNotLike then None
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
