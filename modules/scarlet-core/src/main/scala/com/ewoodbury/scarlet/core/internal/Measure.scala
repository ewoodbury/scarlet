package com.ewoodbury.scarlet.core.internal

/**
 * One aggregate over a single source column.
 *
 * Every group also emits its row count, and that count is not a measure. Present counts non-null
 * values of one column. It is zero when every value is null, and zero on an empty group. A sum of
 * an int widens to long. A sum of a float or a double is a double. Min and max keep the source
 * kind. Distinct is an exact count of an int, a long, or a string. StdDev and Variance are double
 * aggregates of a numeric column, with the sample denominator (`n - 1`) or the population one
 * (`n`). Pick keeps a value of the source column: AnyValue the first non-null, First the first
 * row's value, Last the last row's value; a present `when` column keeps only rows whose value is
 * true. StringAgg joins the non-null Utf8 values with a separator (None when SQL NULL) in the
 * optional order keys' order, each key ascending or descending and nulls first or last. Quantile
 * keeps the column's values in one primitive array for all groups and returns the continuous
 * interpolated value (`discrete = false`) or the discrete order statistic, ascending or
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
  case Pick(column: Int, how: PickKind, when: Option[Int])
  case StringAgg(
      column: Int,
      separator: Option[String],
      orders: Vector[(Int, Boolean, Boolean)],
  )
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
    case Pick(c, _, _) => c
    case StringAgg(c, _, _) => c
    case Quantile(c, _, _, _, _) => c

  /** Every input column the measure reads: its source, any filter column, and any order keys. */
  def columns: List[Int] = this match
    case Pick(c, _, when) => c :: when.toList
    case StringAgg(c, _, orders) => c :: orders.map(_._1).toList
    case Quantile(c, _, _, _, _) => c :: Nil
    case Sum(c) => c :: Nil
    case Min(c) => c :: Nil
    case Max(c) => c :: Nil
    case Distinct(c) => c :: Nil
    case Present(c) => c :: Nil
    case StdDev(c, _) => c :: Nil
    case Variance(c, _) => c :: Nil

  /** The same measure over another ordinal. */
  def moved(at: Int => Int): Measure = this match
    case Sum(c) => Sum(at(c))
    case Min(c) => Min(at(c))
    case Max(c) => Max(at(c))
    case Distinct(c) => Distinct(at(c))
    case Present(c) => Present(at(c))
    case StdDev(c, sample) => StdDev(at(c), sample)
    case Variance(c, sample) => Variance(at(c), sample)
    case Pick(c, how, when) => Pick(at(c), how, when.map(at))
    case StringAgg(c, separator, orders) =>
      StringAgg(at(c), separator, orders.map((o, d, n) => (at(o), d, n)))
    case Quantile(c, p, discrete, descending, label) =>
      Quantile(at(c), p, discrete, descending, label)

private[scarlet] enum PickKind:
  case AnyValue, First, Last
