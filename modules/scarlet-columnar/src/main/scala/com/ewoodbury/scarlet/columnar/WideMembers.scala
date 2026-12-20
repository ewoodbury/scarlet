package com.ewoodbury.scarlet.columnar

import com.ewoodbury.scarlet.core.*

/**
 * Equality against a list of literals.
 *
 * A null column value does not pass. A value passes when one literal equals it. An empty list
 * keeps nothing.
 */
private[scarlet] object WideMembers:

  def accepts(literal: ColumnLiteral): Boolean = literal match
    case ColumnLiteral.Int32s(_) | ColumnLiteral.Int64s(_) | ColumnLiteral.Float64s(_) |
        ColumnLiteral.Bools(_) | ColumnLiteral.Utf8s(_) | ColumnLiteral.Decimals(_, _, _) =>
      true
    case ColumnLiteral.Int32(_) | ColumnLiteral.Int64(_) | ColumnLiteral.Float64(_) |
        ColumnLiteral.Bool(_) | ColumnLiteral.Utf8(_) | ColumnLiteral.Decimal(_, _, _) =>
      false

  def filter(batch: ColumnBatch, ordinal: Int, literal: ColumnLiteral): ColumnBatch =
    literal match
      case ColumnLiteral.Int32s(values) =>
        ColumnKernel.filterInt32(batch, ordinal, value => values.contains(value))
      case ColumnLiteral.Int64s(values) =>
        ColumnKernel.filterInt64(batch, ordinal, value => values.contains(value))
      case ColumnLiteral.Float64s(values) =>
        ColumnKernel.filterFloat64(batch, ordinal, value => values.contains(value))
      case ColumnLiteral.Bools(values) =>
        ColumnKernel.filterBool(batch, ordinal, value => values.contains(value))
      case ColumnLiteral.Utf8s(values) =>
        ColumnKernel.filterUtf8ByValues(batch, ordinal, values)
      case ColumnLiteral.Decimals(precision, scale, values) =>
        WideDecimal.oneOf(batch, ordinal, precision, scale, values)
      case ColumnLiteral.Int32(_) | ColumnLiteral.Int64(_) | ColumnLiteral.Float64(_) |
          ColumnLiteral.Bool(_) | ColumnLiteral.Utf8(_) | ColumnLiteral.Decimal(_, _, _) =>
        throw new IllegalArgumentException("a list is not a filter")
