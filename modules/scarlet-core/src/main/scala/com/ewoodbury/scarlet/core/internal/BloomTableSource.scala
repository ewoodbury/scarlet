package com.ewoodbury.scarlet.core.internal

import com.ewoodbury.scarlet.core.{ColumnarCursor, TablePredicate, TableSource}

/**
 * A [[TableSource]] that evaluates a runtime join bloom inside its scan. An implementation must
 * drop rows whose key is definitely absent from the bloom before decoding payload columns (when
 * the bloom column resolves to a supported kind), but must keep every row the bloom cannot rule
 * out (including null keys). The engine records that the scan applied the bloom and may skip its
 * residual probe-batch filter for that scan, so ignoring the bloom here would lose rows. Sources
 * that do not implement this ignore the bloom and scan normally.
 */
private[scarlet] trait BloomTableSource extends TableSource:

  def scan(
      projection: Option[Seq[String]],
      limit: Option[Long],
      predicate: Option[TablePredicate],
      bloom: Option[ScanBloom],
      bloomColumn: Option[String],
  ): ColumnarCursor
