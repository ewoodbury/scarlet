package com.ewoodbury.scarlet.columnar.internal

import scala.annotation.tailrec

import com.ewoodbury.scarlet.core.internal.Check.require

/**
 * A published batch. `length` is the row count every column shares. The batch does not copy column
 * buffers. Construction notes a batch on the installed [[MetricsSink]].
 */
private[scarlet] final class ColumnBatch(
    val schema: IndexedSeq[LogicalType],
    val columns: IndexedSeq[Column],
    val length: Int,
):
  require(length >= 0, s"length must be >= 0, got $length")
  require(
    schema.size == columns.size,
    s"schema width ${schema.size} does not match ${columns.size} columns",
  )
  checkColumns(schema.iterator, columns.iterator, 0)
  ColumnMetrics.batch()

  @tailrec
  private def checkColumns(
      kinds: Iterator[LogicalType],
      checked: Iterator[Column],
      ordinal: Int,
  ): Unit =
    if checked.hasNext then
      val column = checked.next()
      val expected = kinds.next()
      require(
        column.logicalType == expected,
        s"column $ordinal is ${column.logicalType}, schema says $expected",
      )
      require(
        column.length == length,
        s"column $ordinal length ${column.length} does not match batch length $length",
      )
      checkColumns(kinds, checked, ordinal + 1)
