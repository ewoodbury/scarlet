package com.ewoodbury.scarlet.columnar.internal

/** Physical type of one column. Nested values are not in this set. */
private[scarlet] enum LogicalType:
  case Int32, Int64, Float64, Bool, Utf8Dict, Float32, Date, Timestamp, Time, Binary, Uuid
  case Decimal(precision: Int, scale: Int)
