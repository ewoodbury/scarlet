package com.ewoodbury.scarlet.core.internal

/**
 * The order of floating point values: NaN is equal to itself and larger than every other number,
 * and `-0.0` is equal to `0.0`. DuckDB and Spark have the same order. Java's operators are false
 * for NaN, and `Double.compare` puts `-0.0` before `0.0`, so neither is used for a query's values.
 *
 * A `Float` widens to a `Double` without a change of its order.
 */
private[scarlet] object FloatOrder:

  // Only a NaN is not equal to itself. The plain test is first, as it decides nearly every row.
  inline def above(left: Double, right: Double): Boolean =
    left > right || (left != left && right == right)

  inline def atLeast(left: Double, right: Double): Boolean =
    left >= right || left != left

  inline def same(left: Double, right: Double): Boolean =
    left == right || (left != left && right != right)

  def compare(left: Double, right: Double): Int =
    if left < right then -1
    else if left > right then 1
    else if left == right then 0
    else java.lang.Boolean.compare(left != left, right != right)

  def passes(op: CompareOp, left: Double, right: Double): Boolean = op match
    case CompareOp.Gt => above(left, right)
    case CompareOp.Ge => atLeast(left, right)
    case CompareOp.Lt => above(right, left)
    case CompareOp.Le => atLeast(right, left)
    case CompareOp.Eq => same(left, right)
    case CompareOp.Ne => !same(left, right)
    case CompareOp.Like | CompareOp.Unlike =>
      throw new IllegalArgumentException("a pattern is not ordered")
