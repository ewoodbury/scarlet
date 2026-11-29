package com.ewoodbury.scarlet.core

/**
 * One aggregate over a single source column.
 *
 * Count is not a measure. Every group emits it. A sum of an int widens to long. A sum of a float
 * or a double is a double. Min and max keep the source kind. Distinct is an exact count of an int,
 * a long, or a string.
 */
enum Measure:
  case Sum(column: Int)
  case Min(column: Int)
  case Max(column: Int)
  case Distinct(column: Int)
