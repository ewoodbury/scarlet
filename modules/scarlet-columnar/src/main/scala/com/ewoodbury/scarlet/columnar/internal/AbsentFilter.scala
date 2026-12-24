package com.ewoodbury.scarlet.columnar.internal

import java.util.Arrays

/**
 * Rows whose predicate column is null.
 *
 * Inequality with false on a non-bool column is that compare. A present value does not pass. The
 * gathered row keeps every column's validity, so a null partner stays null and a stored zero stays
 * present.
 */
private[columnar] object AbsentFilter:

  def keep(batch: ColumnBatch, ordinal: Int): ColumnBatch =
    val column = columnAt(batch, ordinal)
    val chosen = absentRows(column)
    val columns =
      batch.columns.map(source =>
        ColumnBatches.gather(source, chosen, chosen.length, chosen.length),
      )
    val kept =
      new ColumnBatch(columns.map(_.logicalType).toVector, columns.toVector, chosen.length)
    // No row kept: drop the source dictionaries too.
    if chosen.length == 0 then ColumnBatches.compactDictionaries(kept) else kept

  private def columnAt(batch: ColumnBatch, ordinal: Int): Column =
    batch.columns
      .lift(ordinal)
      .getOrElse(
        throw new IllegalArgumentException(s"column $ordinal outside width ${batch.columns.size}"),
      )

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def absentRows(column: Column): Array[Int] =
    val keep = new Array[Int](column.length)
    var written = 0
    var row = 0
    while (row < column.length) {
      if (!column.isValid(row)) then
        keep(written) = row
        written += 1
      row += 1
    }
    Arrays.copyOf(keep, written)
