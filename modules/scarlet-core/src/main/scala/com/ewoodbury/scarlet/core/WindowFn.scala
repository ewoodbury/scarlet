package com.ewoodbury.scarlet.core

/**
 * One ranking window function. The result is an Int64 column that is never null.
 *
 * `row_number` is the 1-based offset in the partition, after the window order. `rank` shares a
 * number on a tie and then skips. `dense_rank` shares a number and does not skip. A later PR can
 * add running aggregates.
 */
enum WindowFn:
  case RowNumber
  case Rank
  case DenseRank

  def defaultName: String = this match
    case RowNumber => "row_number"
    case Rank => "rank"
    case DenseRank => "dense_rank"

/** One window result appended after the input columns. `name` is the output field. */
final case class WindowCall(fn: WindowFn, name: String)
