package com.ewoodbury.scarlet.columnar

import com.ewoodbury.scarlet.core.*

/**
 * Equality against a list of literals, and a Float32 column against one Float32 literal.
 *
 * A null column value does not pass. A value passes when one literal equals it. An empty list
 * keeps nothing. A NaN does not pass a Float32 compare.
 */
private[scarlet] object WideMembers:

  def accepts(literal: ColumnLiteral): Boolean = literal match
    case ColumnLiteral.Int32s(_) | ColumnLiteral.Int64s(_) | ColumnLiteral.Float64s(_) |
        ColumnLiteral.Float32s(_) | ColumnLiteral.Bools(_) | ColumnLiteral.Utf8s(_) |
        ColumnLiteral.Decimals(_, _, _) =>
      true
    case ColumnLiteral.Int32(_) | ColumnLiteral.Int64(_) | ColumnLiteral.Float64(_) |
        ColumnLiteral.Float32(_) | ColumnLiteral.Bool(_) | ColumnLiteral.Utf8(_) |
        ColumnLiteral.Decimal(_, _, _) =>
      false

  def filter(batch: ColumnBatch, ordinal: Int, literal: ColumnLiteral): ColumnBatch =
    literal match
      case ColumnLiteral.Int32s(values) =>
        ColumnKernel.filterInt32(batch, ordinal, value => values.contains(value))
      case ColumnLiteral.Int64s(values) =>
        ColumnKernel.filterInt64(batch, ordinal, value => values.contains(value))
      case ColumnLiteral.Float64s(values) =>
        ColumnKernel.filterFloat64(batch, ordinal, value => values.contains(value))
      case ColumnLiteral.Float32s(_) =>
        val compare = ColumnCompare(CompareOp.Eq, literal)
        filterFloat(batch, ordinal, value => compare.keep(Cell.Float32(value)))
      case ColumnLiteral.Bools(values) =>
        ColumnKernel.filterBool(batch, ordinal, value => values.contains(value))
      case ColumnLiteral.Utf8s(values) =>
        ColumnKernel.filterUtf8ByValues(batch, ordinal, values)
      case ColumnLiteral.Decimals(precision, scale, values) =>
        WideDecimal.oneOf(batch, ordinal, precision, scale, values)
      case ColumnLiteral.Int32(_) | ColumnLiteral.Int64(_) | ColumnLiteral.Float64(_) |
          ColumnLiteral.Float32(_) | ColumnLiteral.Bool(_) | ColumnLiteral.Utf8(_) |
          ColumnLiteral.Decimal(_, _, _) =>
        throw new IllegalArgumentException("a list is not a filter")

  /** Keeps rows whose Float32 value passes `predicate`. A null does not, and is not passed in. */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  def filterFloat(batch: ColumnBatch, ordinal: Int, predicate: Float => Boolean): ColumnBatch =
    val column = float32(ColumnKernel.columnAt(batch, ordinal), ordinal)
    val length = column.length
    val in = column.values
    val words = column.validity.words
    val out = new Array[Float](length)
    val selection = new Array[Int](length)
    var count = 0
    var row = 0
    while (row < length) {
      if (Validity.isSet(words, row)) then
        val value = in(row)
        if (predicate(value)) then
          out(count) = value
          selection(count) = row
          count += 1
      row += 1
    }
    val filtered = Float32Column.of(out, Validity.prefixValid(length, count), count)
    if (batch.columns.length == 1) then new ColumnBatch(batch.schema, Vector(filtered), count)
    else
      val columns = Vector.tabulate(batch.columns.length) { index =>
        if (index == ordinal) then filtered
        else ColumnKernel.compact(ColumnKernel.columnAt(batch, index), selection, count, length)
      }
      new ColumnBatch(batch.schema, columns, count)

  private def float32(column: Column, ordinal: Int): Float32Column = column match
    case values: Float32Column => values
    case other =>
      throw new IllegalArgumentException(
        s"column $ordinal is ${other.logicalType}, expected Float32",
      )
