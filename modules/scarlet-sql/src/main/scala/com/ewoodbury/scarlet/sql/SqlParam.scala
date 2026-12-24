package com.ewoodbury.scarlet.sql

import com.ewoodbury.scarlet.core.BinaryBytes

/**
 * One bound value for a `?` placeholder.
 *
 * The statement stays text. A value is never parsed as SQL. Beside a column it converts to that
 * column's kind the same way a literal does: an integer takes the column's scale, a string beside
 * text stays text, and a date-shaped string or a date parameter takes the temporal kind of the
 * column.
 */
enum SqlParam:
  case Null
  case Int(value: Long)
  case Fractional(value: Double)
  case Bool(value: Boolean)
  case Text(value: String)
  case Bytes(value: BinaryBytes)
  case Date(days: scala.Int)
  case Timestamp(micros: Long)
  case Time(micros: Long)
  case Uuid(msb: Long, lsb: Long)

/**
 * The parameters bound for the statement currently converting on this thread.
 *
 * Indexes are the 1-based positions JSQLParser assigns. `?` is positional. `?2` is that fixed
 * index. A count or index that does not match the list is a user error.
 */
