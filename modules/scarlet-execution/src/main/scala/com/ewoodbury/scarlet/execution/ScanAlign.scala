package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.columnar.internal.{AbsentColumns, Column, ColumnBatch, WideBatch}
import com.ewoodbury.scarlet.core.ColumnField
import com.ewoodbury.scarlet.core.internal.{WideColumns, WideInput}

/**
 * Reads the columns of `schema` that the scan gives, and puts them at their places in it. The
 * others are null in every row.
 */
private[execution] final class ScanAlign(
    schema: Vector[ColumnField],
    scan: TableScanStream.ScanPartitions,
):
  /** The columns to read, in the scan's order. */
  val names: Vector[String] =
    val wanted = schema.map(_.name).toSet
    scan.projection.getOrElse(scan.schema.map(_.name)).filter(wanted.contains)

  private val byName = names.zipWithIndex.toMap
  private val slots = schema.map(field => byName.getOrElse(field.name, -1)).toArray
  private val asRead = slots.sameElements(names.indices)

  def open(): ScanAlign.Worker = new ScanAlign.Worker(schema, slots, asRead)

private[execution] object ScanAlign:

  /** The columns that are not read are the same objects from batch to batch, for one worker. */
  @SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.SeqApply"))
  final class Worker private[ScanAlign] (
      schema: Vector[ColumnField],
      slots: Array[Int],
      asRead: Boolean,
  ):
    private var blanks = Vector.empty[Column]
    private var blankRows = -1

    def apply(inputs: Vector[WideInput], rows: Int): ColumnBatch =
      if inputs.isEmpty then
        // No column was read: every output column is null in every row.
        if rows != blankRows then
          val zeros = AbsentColumns.atLeast(rows)
          blanks = schema.map(field => zeros.ofKind(field.kind, rows))
          blankRows = rows
        new ColumnBatch(blanks.map(_.logicalType), blanks, rows)
      else
        val read = WideBatch.encode(WideColumns(inputs))
        if asRead then read
        else
          if rows != blankRows then
            val zeros = AbsentColumns.atLeast(rows)
            blanks = schema.map(field => zeros.ofKind(field.kind, rows))
            blankRows = rows
          val all = blanks.zipWithIndex.map { (blank, at) =>
            val slot = slots(at)
            if slot >= 0 then read.columns(slot) else blank
          }
          new ColumnBatch(all.map(_.logicalType), all, rows)
