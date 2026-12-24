package com.ewoodbury.scarlet.parquet

import com.ewoodbury.scarlet.core.ColumnField

/**
 * The row-group statistics the filter pushdown reads: the row count, the null count when the file
 * carries one, and the min/max when the column is integer-like (Int32, Int64, or a decimal,
 * compared as unscaled longs). Absent values mean "the file does not say", never zero.
 */
final case class ColumnStatistics(
    name: String,
    numRows: Long,
    nullCount: Option[Long],
    min: Option[Long],
    max: Option[Long],
):
  /** True when the file proves every row in the group is null for this column. */
  def allNull: Boolean = nullCount.exists(_ == numRows)

/**
 * A row-group skip predicate for [[ParquetReader.read]] and [[ParquetReader.batches]]. A group is
 * read only when the filter says it may contain matching rows; skipping happens strictly from
 * row-group statistics (min/max, null count), so the result is identical to filtering after the
 * read. A filter never skips a group it cannot prove empty from the statistics.
 */
enum RowGroupFilter:

  /** Keep a group only when its integer-like column can hold a value in `[low, high]`. */
  case IntRange(column: String, low: Long, high: Long)

  /** Keep a group only when its column is not entirely null. */
  case NotNull(column: String)

  /** The column the predicate names. */
  def columnName: String = this match
    case IntRange(column, _, _) => column
    case NotNull(column) => column

  /**
   * Whether this group may contain rows the filter would keep. A group of entirely null values
   * matches neither predicate; without a bound the file does not give, the group may match.
   */
  def mayMatch(stats: ColumnStatistics): Boolean = this match
    case IntRange(column, low, high) if stats.name == column =>
      !stats.allNull && stats.min.forall(_ <= high) && stats.max.forall(_ >= low)
    case NotNull(column) if stats.name == column => !stats.allNull
    case _ => true

object RowGroupFilter:

  /** An inclusive range on an integer-like column; the bounds must be ordered. */
  def between(column: String, low: Long, high: Long): RowGroupFilter =
    require(low <= high, s"the range low bound $low is above the high bound $high")
    IntRange(column, low, high)

  /** A not-entirely-null predicate on one column. */
  def notNull(column: String): RowGroupFilter = NotNull(column)

  /** Every declared column must exist in the schema the reader was given. */
  def requireKnown(filter: RowGroupFilter, schema: Vector[ColumnField]): Unit =
    val names = schema.map(_.name).toSet
    filter match
      case RowGroupFilter.IntRange(column, _, _) =>
        require(names.contains(column), s"filter column '$column' is not in the schema")
      case RowGroupFilter.NotNull(column) =>
        require(names.contains(column), s"filter column '$column' is not in the schema")
end RowGroupFilter
