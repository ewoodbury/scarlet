package com.ewoodbury.scarlet.core.internal

import com.ewoodbury.scarlet.core.{ColumnarCursor, TableCompareOp, TablePredicate}

/**
 * A column-to-column comparison pushed into a scan as a hint, by column name. Like a
 * [[TablePredicate]], a source may drop rows it proves cannot match, but must keep every row it
 * cannot decide; the engine still evaluates the original filter, so ignoring the hint is always
 * correct. A null on either side never matches.
 */
private[scarlet] final case class ScanColumnCompare(
    left: String,
    op: TableCompareOp,
    right: String,
)

/**
 * A table source that can apply [[ScanColumnCompare]] hints during the scan, before the batch is
 * built. Sources that do not implement this ignore column compares; the engine still applies the
 * full residual filter.
 */
private[scarlet] trait ColumnCompareSource:

  def scanWithCompares(
      projection: Option[Seq[String]],
      limit: Option[Long],
      predicate: Option[TablePredicate],
      compares: Vector[ScanColumnCompare],
  ): ColumnarCursor
