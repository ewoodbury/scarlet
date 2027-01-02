package com.ewoodbury.scarlet.parquet.internal

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.parquet.ColumnStatistics

/**
 * Sound row-group pruning for a pushed [[TablePredicate]]. A predicate returns `true` whenever the
 * file's statistics cannot prove the group empty, so a matching row is never dropped. This is the
 * integer-like view used by callers that carry only [[ColumnStatistics]]; the full row-group
 * decision, including text, binary, float, boolean, and page bounds, is [[ParquetPageEval]].
 */
private[parquet] object PredicatePrune:

  def mayMatch(
      predicate: TablePredicate,
      schema: Vector[ColumnField],
      stats: Vector[ColumnStatistics],
  ): Boolean =
    ParquetPageEval.groupMayMatch(predicate, schema, stats, Vector.empty)
