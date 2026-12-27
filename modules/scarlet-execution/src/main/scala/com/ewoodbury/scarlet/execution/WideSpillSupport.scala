package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.EngineConfig

/**
 * Helpers shared by the wide spill writers, which run once per batch, file, or call and decode
 * rows that are already boxed [[Row]]s. Key-estimate functions stay in each writer: their column
 * counts differ (the seen index is estimated in one and not the other).
 */
private[execution] object WideSpillSupport:

  def fileSize(file: SpillFile): Long =
    val path = file.location
    if java.nio.file.Files.exists(path) then java.nio.file.Files.size(path) else 0L

  /** Rows per spill file for the caller's estimated bytes per row. */
  def chunkRows(conf: EngineConfig, perRow: Long): Int =
    val n = (math.max(conf.spillBudgetBytes, 1L) / math.max(perRow, 1L)).toInt
    math.max(n, 1)

  /**
   * Decodes `batch` written with `fields` plus a trailing Int64 index field and rebuilds
   * `(index, Row)`. `what` names the index in the error text ("seen index" / "gather index").
   */
  def decode(
      batch: ColumnBatch,
      fields: Vector[ColumnField],
      trailing: ColumnField,
      what: String,
  ): Vector[(Long, Row)] =
    if batch.length == 0 then Vector.empty[(Long, Row)]
    else
      WideBatch
        .decode(batch, fields :+ trailing)
        .iterator
        .map { row =>
          val at = row.cells.lift(fields.size) match
            case Some(Cell.Int64(value)) => value
            case other =>
              throw new IllegalStateException(s"expected $what, found $other")
          (at, Row(fields, row.cells.take(fields.size)))
        }
        .toVector

  /** The numeric, float, bool, and dictionary types every spill writer can scatter. */
  def scatterable(batch: ColumnBatch, extra: Column => Boolean): Boolean =
    batch.columns.forall {
      case _: Int32Column | _: Int64Column | _: Float64Column | _: Float32Column | _: BoolColumn |
          _: DictUtf8Column =>
        true
      case column => extra(column)
    }
