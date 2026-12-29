package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.{ColumnBatch, ColumnarFallback}
import com.ewoodbury.scarlet.core.{MemoryLimitExceededException, QueryOptions}

import Executor.Columns

/**
 * Concatenates the partitions of two same-kind sides. A mismatched pair is a decline.
 *
 * The copy holds both inputs and the output, so a matched pair is checked against
 * `QueryOptions.current.memoryLimitBytes` before concatenating, at 32 bytes a row across three
 * copies. Two empty sides estimate zero. No limit keeps today's behavior.
 */
private[execution] object ColumnsConcat:

  def apply(left: Columns, right: Columns): Columns = (left, right) match
    case (Columns.Ints(a), Columns.Ints(b)) =>
      checkWorkingSet(a, b)
      Columns.Ints(a ++ b)
    case (Columns.Longs(a), Columns.Longs(b)) =>
      checkWorkingSet(a, b)
      Columns.Longs(a ++ b)
    case (Columns.Floats(a), Columns.Floats(b)) =>
      checkWorkingSet(a, b)
      Columns.Floats(a ++ b)
    case (Columns.Pairs(a), Columns.Pairs(b)) =>
      checkWorkingSet(a, b)
      Columns.Pairs(a ++ b)
    case (Columns.LongPairs(a), Columns.LongPairs(b)) =>
      checkWorkingSet(a, b)
      Columns.LongPairs(a ++ b)
    case (Columns.LongCounts(a), Columns.LongCounts(b)) =>
      checkWorkingSet(a, b)
      Columns.LongCounts(a ++ b)
    case (Columns.Triples(a), Columns.Triples(b)) =>
      checkWorkingSet(a, b)
      Columns.Triples(a ++ b)
    case (Columns.LongTriples(a), Columns.LongTriples(b)) =>
      checkWorkingSet(a, b)
      Columns.LongTriples(a ++ b)
    case (Columns.Strings(a), Columns.Strings(b)) =>
      checkWorkingSet(a, b)
      Columns.Strings(a ++ b)
    case (Columns.StringPairs(a), Columns.StringPairs(b)) =>
      checkWorkingSet(a, b)
      Columns.StringPairs(a ++ b)
    case (Columns.StringTriples(a), Columns.StringTriples(b)) =>
      checkWorkingSet(a, b)
      Columns.StringTriples(a ++ b)
    case (Columns.Bools(a), Columns.Bools(b)) =>
      checkWorkingSet(a, b)
      Columns.Bools(a ++ b)
    case (Columns.Outer(a, side), Columns.Outer(b, same)) if side == same =>
      checkWorkingSet(a, b)
      Columns.Outer(a ++ b, side)
    case _ =>
      throw new ColumnarFallback(
        "union sides have different columns",
      )

  /** Refuses a concatenation whose estimated bytes exceed `memoryLimitBytes`. */
  private def checkWorkingSet(a: Vector[ColumnBatch], b: Vector[ColumnBatch]): Unit =
    val rows = (a.iterator ++ b.iterator).map(_.length).sum.toLong
    val estimate = rows * 32L * 3L
    QueryOptions.current.memoryLimitBytes.foreach { limit =>
      if estimate > limit then throw new MemoryLimitExceededException(limit, estimate)
    }
