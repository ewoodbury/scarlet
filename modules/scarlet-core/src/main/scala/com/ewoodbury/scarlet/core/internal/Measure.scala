package com.ewoodbury.scarlet.core.internal

/**
 * One aggregate over a single source column.
 *
 * Every group also emits its row count, and that count is not a measure. Present counts non-null
 * values of one column. It is zero when every value is null, and zero on an empty group. A sum of
 * an int widens to long. A sum of a float or a double is a double. Min and max keep the source
 * kind. Distinct is an exact count of an int, a long, or a string.
 */
private[scarlet] enum Measure:
  case Sum(column: Int)
  case Min(column: Int)
  case Max(column: Int)
  case Distinct(column: Int)
  case Present(column: Int)

  /** The source column. */
  def source: Int = this match
    case Sum(c) => c
    case Min(c) => c
    case Max(c) => c
    case Distinct(c) => c
    case Present(c) => c

  /** The same measure over another ordinal. */
  def moved(at: Int => Int): Measure = this match
    case Sum(c) => Sum(at(c))
    case Min(c) => Min(at(c))
    case Max(c) => Max(at(c))
    case Distinct(c) => Distinct(at(c))
    case Present(c) => Present(at(c))
