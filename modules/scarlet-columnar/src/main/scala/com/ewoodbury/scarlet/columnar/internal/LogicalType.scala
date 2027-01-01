package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.ColumnKind

/** Physical type of one column. A nested column has its whole kind here. */
private[scarlet] enum LogicalType:
  case Int32, Int64, Float64, Bool, Utf8Dict, Float32, Date, Timestamp, Time, Binary, Uuid
  case Decimal(precision: Int, scale: Int)
  case Nested(kind: ColumnKind.Nested)
