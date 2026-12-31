package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * Turns finished column slices of one wide plan into public [[ColumnarBatch]] values without
 * decoding rows. A width, kind, or decimal mismatch still decodes through [[ResultRows]]. An
 * outer-join absence mark stays here: the row decoder reads validity, and a null placeholder is
 * written on a copy. A repeated name is built by ordinal. Output arrays are held against the query
 * memory account while they are built, and text characters are charged too.
 */
private[execution] object ColumnarResult:

  def of(
      finished: Seq[Partition[WideColumnExchange.ColumnSlice]],
      expected: Option[Vector[ColumnField]],
      query: QueryContext,
  ): Vector[ColumnarBatch] =
    query.memory.holder { held =>
      ResultRows.scoped(query.memory) { rows =>
        var textBytes = 0L
        try
          val presence = new ColumnSliceInputs.PresenceCache
          finished.iterator.map { part =>
            val slices = WideColumnExchange.slicesOf(part)
            val fields = slices.headOption
              .map(_.fields)
              .filter(_.nonEmpty)
              .orElse(expected)
              .getOrElse(
                Vector.empty[ColumnField],
              )
            if fields.isEmpty then BatchAccess.create(Vector.empty)
            else
              ColumnSliceInputs.inputs(
                slices.map(_.batch),
                fields,
                presence,
                allowAbsence = true,
                lazyText = true,
              ) match
                case Some(inputs) =>
                  val unique = fields.map(_.name).distinct.size == fields.size
                  val table =
                    if unique then WideColumns(inputs) else WideColumns.positional(inputs)
                  held.add(table)
                  textBytes += reserveText(table, query)
                  if unique then table.columnar else BatchAccess.positional(inputs)
                case None =>
                  ColumnarBatch.fromRows(decode(slices, rows), fields)
          }.toVector
        finally
          if textBytes > 0L then
            val _ = query.memory.release(textBytes)
      }
    }

  private def decode(
      slices: Seq[WideColumnExchange.ColumnSlice],
      rows: ResultRows,
  ): Vector[Row] =
    slices.flatMap(slice => rows.of(slice.fields, slice.batch)).toVector

  /**
   * Charges the string objects of columns that carry a materialized value per row, which
   * [[WideArrays]] leaves out for columns whose owner may outlive the query.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def reserveText(table: WideColumns, query: QueryContext): Long =
    var bytes = 0L
    table.columns.foreach {
      case column: WideUtf8 if column.coded.isEmpty =>
        val values = column.values
        val present = column.present
        var row = 0
        while row < values.length do
          if present(row) then
            val text = values(row)
            if text ne null then bytes += HeapArrays.EmptyString + HeapArrays.bytes(text.length, 2)
          row += 1
      case _ => ()
    }
    if bytes > 0L then
      val _ = query.memory.reserve(bytes)
      bytes
    else 0L
