package com.ewoodbury.scarlet.execution.schema

private[execution] enum ColumnType:
  case Int32, Int64, Float64, Bool, Utf8Dict, Float32

/**
 * `Absence` is a missing outer-join partner. It is not [[NullPolicy.Nullable]].
 */
private[execution] enum NullPolicy:
  case Present, Nullable, Absence

private[execution] final case class ColumnLayout(columnType: ColumnType, nullPolicy: NullPolicy)

private[execution] enum Output:
  case Columns(columns: Vector[ColumnLayout])

  /**
   * `(Int32, Int64)` written by an int-to-long `mapValues`. Both columns keep the child's null
   * policy. This is not [[KindTable.AssumedIntLong]] and not [[KindTable.ProbeSum]].
   */
  case IntLongPairs(columns: Vector[ColumnLayout])
  case Opaque(reason: String)
