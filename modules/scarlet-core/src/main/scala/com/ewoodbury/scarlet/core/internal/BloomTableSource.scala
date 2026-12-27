package com.ewoodbury.scarlet.core.internal

import com.ewoodbury.scarlet.core.{ColumnarCursor, TablePredicate, TableSource}

/**
 * A [[TableSource]] that can evaluate a runtime join bloom inside its scan. A source that
 * implements this may drop rows whose key is definitely absent from the bloom before decoding
 * payload columns, but must keep every row the bloom cannot rule out (including null keys); the
 * engine still applies the full residual filter. Sources that do not implement this ignore the
 * bloom and scan normally.
 */
private[scarlet] trait BloomTableSource extends TableSource:

  def scan(
      projection: Option[Seq[String]],
      limit: Option[Long],
      predicate: Option[TablePredicate],
      bloom: Option[ScanBloom],
      bloomColumn: Option[String],
  ): ColumnarCursor

  /** Like [[scan]] with a bloom, and column-to-column compares stay active beside the bloom. */
  def scanFiltered(
      projection: Option[Seq[String]],
      limit: Option[Long],
      predicate: Option[TablePredicate],
      bloom: Option[ScanBloom],
      bloomColumn: Option[String],
      compares: Vector[ScanColumnCompare],
  ): ColumnarCursor
