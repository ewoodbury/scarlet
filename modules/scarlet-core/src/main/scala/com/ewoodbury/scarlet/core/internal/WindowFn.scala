package com.ewoodbury.scarlet.core.internal

import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

/**
 * One window function. Ranking results are Int64 and never null.
 *
 * `row_number` is the 1-based offset in the partition, after the window order. `rank` shares a
 * number on a tie and then skips. `dense_rank` shares a number and does not skip. `percent_rank`
 * is `(rank - 1) / (partition size - 1)`, or 0 for a single-row partition. `cume_dist` is the
 * number of rows in the partition up to and including the peer group, divided by the partition
 * size. Both are Float64 and never null, and need no ORDER BY. `sum`, `count`, and `avg` use the
 * whole partition when there is no ORDER BY, otherwise RANGE unbounded preceding to the current
 * row, with peers included. A sum or average is null when no value was present. `min` and `max`
 * preserve the value kind, skip nulls, and are null when no value was present. `count(*)` counts
 * rows. `count` of a column counts non-null values. `lag` and `lead` read a literal offset from
 * the current row in the partition order, default 1, and may name a literal default when that row
 * is outside the partition. `first_value` and `last_value` use the window frame. `nth_value` reads
 * the nth row of the frame, null when the frame has fewer than `n` rows. `IGNORE NULLS` on lag,
 * lead, first_value, last_value, and nth_value skips null source rows; the default is RESPECT
 * NULLS. `ntile` splits each partition into a literal positive number of buckets as evenly as
 * possible, the earlier buckets taking the extra rows, and numbers rows 1-based in the partition
 * order.
 */
private[scarlet] enum WindowFn:
  case RowNumber
  case Rank
  case DenseRank
  case PercentRank
  case CumeDist
  case Sum(column: Int)
  case Min(column: Int)
  case Max(column: Int)
  case Count(column: Int)
  case CountStar
  case Avg(column: Int)
  case Lag(column: Int, offset: Int, default: Option[ColumnLiteral], ignoreNulls: Boolean = false)
  case Lead(column: Int, offset: Int, default: Option[ColumnLiteral], ignoreNulls: Boolean = false)
  case FirstValue(column: Int, ignoreNulls: Boolean = false)
  case LastValue(column: Int, ignoreNulls: Boolean = false)
  case Ntile(buckets: Int)
  case NthValue(column: Int, nth: Int, ignoreNulls: Boolean = false)

  def defaultName: String = this match
    case RowNumber => "row_number"
    case Rank => "rank"
    case DenseRank => "dense_rank"
    case PercentRank => "percent_rank"
    case CumeDist => "cume_dist"
    case Sum(_) => "sum"
    case Min(_) => "min"
    case Max(_) => "max"
    case Count(_) | CountStar => "count"
    case Avg(_) => "avg"
    case Lag(_, _, _, _) => "lag"
    case Lead(_, _, _, _) => "lead"
    case FirstValue(_, _) => "first_value"
    case LastValue(_, _) => "last_value"
    case Ntile(_) => "ntile"
    case NthValue(_, _, _) => "nth_value"

private[scarlet] object WindowFn:

  /** The input column that the function reads, if it reads one. */
  def source(fn: WindowFn): Option[Int] = fn match
    case WindowFn.Sum(column) => Some(column)
    case WindowFn.Min(column) => Some(column)
    case WindowFn.Max(column) => Some(column)
    case WindowFn.Count(column) => Some(column)
    case WindowFn.Avg(column) => Some(column)
    case WindowFn.Lag(column, _, _, _) => Some(column)
    case WindowFn.Lead(column, _, _, _) => Some(column)
    case WindowFn.FirstValue(column, _) => Some(column)
    case WindowFn.LastValue(column, _) => Some(column)
    case WindowFn.NthValue(column, _, _) => Some(column)
    case WindowFn.RowNumber | WindowFn.Rank | WindowFn.DenseRank | WindowFn.PercentRank |
        WindowFn.CumeDist | WindowFn.Ntile(_) | WindowFn.CountStar =>
      None

  /** The function reading column `at(column)` instead. */
  def moved(fn: WindowFn, at: Int => Int): WindowFn = fn match
    case WindowFn.Sum(column) => WindowFn.Sum(at(column))
    case WindowFn.Min(column) => WindowFn.Min(at(column))
    case WindowFn.Max(column) => WindowFn.Max(at(column))
    case WindowFn.Count(column) => WindowFn.Count(at(column))
    case WindowFn.Avg(column) => WindowFn.Avg(at(column))
    case call: WindowFn.Lag => call.copy(column = at(call.column))
    case call: WindowFn.Lead => call.copy(column = at(call.column))
    case WindowFn.FirstValue(column, ignore) => WindowFn.FirstValue(at(column), ignore)
    case WindowFn.LastValue(column, ignore) => WindowFn.LastValue(at(column), ignore)
    case WindowFn.NthValue(column, nth, ignore) => WindowFn.NthValue(at(column), nth, ignore)
    case WindowFn.RowNumber | WindowFn.Rank | WindowFn.DenseRank | WindowFn.PercentRank |
        WindowFn.CumeDist | WindowFn.Ntile(_) | WindowFn.CountStar =>
      fn

  /** Output kind of one call, given the input schema. */
  def outputKind(fn: WindowFn, fields: Vector[ColumnField]): ColumnKind = fn match
    case WindowFn.RowNumber | WindowFn.Rank | WindowFn.DenseRank | WindowFn.Count(_) |
        WindowFn.CountStar | WindowFn.Ntile(_) =>
      ColumnKind.Int64
    case WindowFn.PercentRank | WindowFn.CumeDist => ColumnKind.Float64
    case WindowFn.Sum(column) => summed(kindAt(fields, column, "sum"))
    case WindowFn.Min(column) => extremeKind(kindAt(fields, column, "min"))
    case WindowFn.Max(column) => extremeKind(kindAt(fields, column, "max"))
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
    case ColumnKind.Decimal(_, scale) => ColumnKind.Decimal(Decimal38.MaxPrecision, scale)
    case other => throw ScarletFailure.unsupported(s"sum of $other is not supported")

  /** `min` and `max` preserve the value kind, except for kinds with no order. */
  private def extremeKind(kind: ColumnKind): ColumnKind = kind match
    case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float32 | ColumnKind.Float64 |
        ColumnKind.Bool | ColumnKind.Utf8 | ColumnKind.Date | ColumnKind.Timestamp |
        ColumnKind.Time | ColumnKind.Decimal(_, _) =>
      kind
    case other => throw ScarletFailure.unsupported(s"min or max of $other is not supported")

  private def averaged(kind: ColumnKind): ColumnKind = kind match
    case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float64 | ColumnKind.Float32 =>
      ColumnKind.Float64
    case ColumnKind.Decimal(_, _) => ColumnKind.Float64
    case other => throw ScarletFailure.unsupported(s"avg of $other is not supported")

/** One window result appended after the input columns. `name` is the output field. */
private[scarlet] final case class WindowCall(fn: WindowFn, name: String)
