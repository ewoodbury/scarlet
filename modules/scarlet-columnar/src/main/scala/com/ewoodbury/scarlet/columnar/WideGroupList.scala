package com.ewoodbury.scarlet.columnar

import com.ewoodbury.scarlet.core.*

/**
 * Groups a key list and a measure list the one-key and two-key kernels do not run.
 *
 * Output order is first-seen. A null key is dropped. A null measure increments count and is
 * skipped by sum, min, and max. Present counts non-null values and is zero when none were present.
 * Empty keys are one group. Empty input of that group has a zero count and null measures. This
 * does not replace [[WideGroup]]. One int key with sum or present measures over int or long
 * columns runs on [[IntKeyGroupList]], which writes the output columns without boxing a row.
 */
object WideGroupList:

  def aggregate(
      batches: Seq[ColumnBatch],
      fields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
  ): (Vector[ColumnField], ColumnBatch) =
    val out = GroupShape.output(fields, keys, measures).getOrElse {
      throw new IllegalArgumentException(
        s"columns $keys of ${fields.map(_.kind)} do not group",
      )
    }
    IntKeyGroupList.aggregate(batches, fields, keys, measures) match
      case Some(batch) => (out, batch)
      case None =>
        val folded = GroupList.fold(
          fields,
          keys,
          measures,
          batches.flatMap(batch => read(batch, fields, keys, measures)),
        )
        (out, write(out, folded))

  /** Cells the fold does not read stay null, so a bool or decimal beside the group is ignored. */
  private def read(
      batch: ColumnBatch,
      fields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
  ): Vector[Vector[Cell]] =
    val used = keys.toSet ++ measures.map(_.source)
    Vector.tabulate(batch.length) { row =>
      fields.indices.map { ordinal =>
        if used.contains(ordinal) then WideBatch.cellAt(batch, fields, ordinal, row)
        else Cell.Null
      }.toVector
    }

  private def write(fields: Vector[ColumnField], rows: Vector[Vector[Cell]]): ColumnBatch =
    val inputs = fields.zipWithIndex.map { (field, ordinal) =>
      WideInput.ofCells(ColumnField(s"c$ordinal", field.kind), rows.map(row => row(ordinal)))
    }
    WideBatch.encode(WideColumns(inputs))
