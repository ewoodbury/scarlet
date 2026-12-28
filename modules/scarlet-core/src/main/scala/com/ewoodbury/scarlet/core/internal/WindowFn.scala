package com.ewoodbury.scarlet.core.internal

import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

/**
 * One window function. Ranking results are Int64 and never null.
 *
 * `row_number` is the 1-based offset in the partition, after the window order. `rank` shares a
 * number on a tie and then skips. `dense_rank` shares a number and does not skip. `sum`, `count`,
 * and `avg` use the whole partition when there is no ORDER BY, otherwise RANGE unbounded preceding
 * to the current row, with peers included. A sum or average is null when no value was present.
 * `count(*)` counts rows. `count` of a column counts non-null values. `lag` and `lead` read a
 * literal offset from the current row in the partition order, default 1, and may name a literal
 * default when that row is outside the partition. `first_value` and `last_value` use the window
 * frame. `nth_value` reads the nth row of the frame, null when the frame has fewer than `n` rows.
 * `IGNORE NULLS` on lag, lead, first_value, last_value, and nth_value skips null source rows; the
 * default is RESPECT NULLS.
 */
private[scarlet] enum WindowFn:
  case RowNumber
  case Rank
  case DenseRank
  case Sum(column: Int)
  case Count(column: Int)
  case CountStar
  case Avg(column: Int)
  case Lag(column: Int, offset: Int, default: Option[ColumnLiteral], ignoreNulls: Boolean = false)
  case Lead(column: Int, offset: Int, default: Option[ColumnLiteral], ignoreNulls: Boolean = false)
  case FirstValue(column: Int, ignoreNulls: Boolean = false)
  case LastValue(column: Int, ignoreNulls: Boolean = false)
  case NthValue(column: Int, nth: Int, ignoreNulls: Boolean = false)

  def defaultName: String = this match
    case RowNumber => "row_number"
    case Rank => "rank"
    case DenseRank => "dense_rank"
    case Sum(_) => "sum"
    case Count(_) | CountStar => "count"
    case Avg(_) => "avg"
    case Lag(_, _, _, _) => "lag"
    case Lead(_, _, _, _) => "lead"
    case FirstValue(_, _) => "first_value"
    case LastValue(_, _) => "last_value"
    case NthValue(_, _, _) => "nth_value"

private[scarlet] object WindowFn:

  /** Output kind of one call, given the input schema. */
  def outputKind(fn: WindowFn, fields: Vector[ColumnField]): ColumnKind = fn match
    case WindowFn.RowNumber | WindowFn.Rank | WindowFn.DenseRank | WindowFn.Count(_) |
        WindowFn.CountStar =>
      ColumnKind.Int64
    case WindowFn.Sum(column) => summed(kindAt(fields, column, "sum"))
    case WindowFn.Avg(column) => averaged(kindAt(fields, column, "avg"))
    case WindowFn.Lag(column, _, _, _) => kindAt(fields, column, "lag")
    case WindowFn.Lead(column, _, _, _) => kindAt(fields, column, "lead")
    case WindowFn.FirstValue(column, _) => kindAt(fields, column, "first_value")
    case WindowFn.LastValue(column, _) => kindAt(fields, column, "last_value")
    case WindowFn.NthValue(column, _, _) => kindAt(fields, column, "nth_value")

  def fieldOf(call: WindowCall, fields: Vector[ColumnField]): ColumnField =
    ColumnField(call.name, outputKind(call.fn, fields))

  private def kindAt(fields: Vector[ColumnField], ordinal: Int, name: String): ColumnKind =
    fields
      .lift(ordinal)
      .map(_.kind)
      .getOrElse(
        throw new IllegalArgumentException(s"$name column $ordinal outside width ${fields.size}"),
      )

  private def summed(kind: ColumnKind): ColumnKind = kind match
    case ColumnKind.Int32 | ColumnKind.Int64 => ColumnKind.Int64
    case ColumnKind.Float64 | ColumnKind.Float32 => ColumnKind.Float64
    case ColumnKind.Decimal(_, scale) => ColumnKind.Decimal(DecimalRules.MaxPrecision, scale)
    case other => throw new IllegalArgumentException(s"sum of $other is not supported")

  private def averaged(kind: ColumnKind): ColumnKind = kind match
    case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float64 | ColumnKind.Float32 =>
      ColumnKind.Float64
    case ColumnKind.Decimal(_, _) => ColumnKind.Float64
    case other => throw new IllegalArgumentException(s"avg of $other is not supported")

/** One window result appended after the input columns. `name` is the output field. */
private[scarlet] final case class WindowCall(fn: WindowFn, name: String)
