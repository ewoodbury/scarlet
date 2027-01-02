package com.ewoodbury.scarlet.core.internal

/**
 * One aggregate over a single source column.
 *
 * Every group also emits its row count, and that count is not a measure. Present counts non-null
 * values of one column. It is zero when every value is null, and zero on an empty group. A sum of
 * an int widens to long. A sum of a float or a double is a double. Min and max keep the source
 * kind. Distinct is an exact count of an int, a long, or a string. StdDev and Variance are double
 * aggregates of a numeric column, with the sample denominator (`n - 1`) or the population one
 * (`n`). Quantile keeps the column's values in one primitive array for all groups and returns the
 * continuous interpolated value (`discrete = false`) or the discrete order statistic, ascending or
 * descending; `label` is the SQL function name for the output field.
 */
private[scarlet] enum Measure:
  case Sum(column: Int)
  case Min(column: Int)
  case Max(column: Int)
  case Distinct(column: Int)
  case Present(column: Int)
  case StdDev(column: Int, sample: Boolean)
  case Variance(column: Int, sample: Boolean)
  case Quantile(
      column: Int,
      probability: Double,
      discrete: Boolean,
      descending: Boolean,
      label: String,
  )

  /** The source column. */
  def source: Int = this match
    case Sum(c) => c
    case Min(c) => c
    case Max(c) => c
    case Distinct(c) => c
    case Present(c) => c
    case StdDev(c, _) => c
    case Variance(c, _) => c
    case Quantile(c, _, _, _, _) => c

  /** The same measure over another ordinal. */
  def moved(at: Int => Int): Measure = this match
    case Sum(c) => Sum(at(c))
    case Min(c) => Min(at(c))
    case Max(c) => Max(at(c))
    case Distinct(c) => Distinct(at(c))
    case Present(c) => Present(at(c))
    case StdDev(c, sample) => StdDev(at(c), sample)
    case Variance(c, sample) => Variance(at(c), sample)
    case Quantile(c, p, discrete, descending, label) =>
      Quantile(at(c), p, discrete, descending, label)
