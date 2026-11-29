package com.ewoodbury.scarlet.columnar

import com.ewoodbury.scarlet.core.*

/**
 * Groups a key list and a measure list the one-key and two-key kernels do not run.
 *
 * Output order is first-seen. A null key is dropped. A null measure increments count and is
 * skipped by sum, min, and max. Present counts non-null values and is zero when none were present.
 * Empty keys are one group. Empty input of that group has a zero count and null measures. This
 * does not replace [[WideGroup]].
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
    val used = keys.toSet ++ measures.map(ordinalOf)
    Vector.tabulate(batch.length) { row =>
      fields.indices.map { ordinal =>
        if used.contains(ordinal) then cell(batch, ordinal, fields(ordinal).kind, row)
        else Cell.Null
      }.toVector
    }

  private def ordinalOf(measure: Measure): Int = measure match
    case Measure.Sum(column) => column
    case Measure.Min(column) => column
    case Measure.Max(column) => column
    case Measure.Distinct(column) => column
    case Measure.Present(column) => column

  private def cell(batch: ColumnBatch, ordinal: Int, kind: ColumnKind, row: Int): Cell =
    val column = batch.columns.lift(ordinal).getOrElse {
      throw new IllegalArgumentException(s"column $ordinal outside width ${batch.columns.size}")
    }
    if !column.isValid(row) then Cell.Null
    else
      kind match
        case ColumnKind.Int32 =>
          column match
            case values: Int32Column => Cell.Int32(values.values(row))
            case other =>
              throw new IllegalStateException(
                s"column $ordinal is ${other.logicalType}, expected Int32",
              )
        case ColumnKind.Int64 =>
          column match
            case values: Int64Column => Cell.Int64(values.values(row))
            case other =>
              throw new IllegalStateException(
                s"column $ordinal is ${other.logicalType}, expected Int64",
              )
        case ColumnKind.Float64 =>
          column match
            case values: Float64Column => Cell.Float64(values.values(row))
            case other =>
              throw new IllegalStateException(
                s"column $ordinal is ${other.logicalType}, expected Float64",
              )
        case ColumnKind.Float32 =>
          column match
            case values: Float32Column => Cell.Float32(values.values(row))
            case other =>
              throw new IllegalStateException(
                s"column $ordinal is ${other.logicalType}, expected Float32",
              )
        case ColumnKind.Utf8 =>
          column match
            case values: DictUtf8Column => Cell.Utf8(values.dictionary(values.codes(row)))
            case other =>
              throw new IllegalStateException(
                s"column $ordinal is ${other.logicalType}, expected Utf8",
              )
        case ColumnKind.Decimal(precision, scale) =>
          column match
            case values: DecimalColumn if values.precision == precision && values.scale == scale =>
              Cell.Decimal(precision, scale, values.values(row))
            case other =>
              throw new IllegalStateException(
                s"column $ordinal is ${other.logicalType}, expected decimal($precision, $scale)",
              )
        case other => throw new IllegalArgumentException(s"group column $other is not supported")

  private def write(fields: Vector[ColumnField], rows: Vector[Vector[Cell]]): ColumnBatch =
    val columns = fields.zipWithIndex.map { (field, ordinal) =>
      column(field.kind, rows.map(row => row(ordinal)))
    }
    new ColumnBatch(columns.map(_.logicalType), columns, rows.size)

  private def column(kind: ColumnKind, cells: Vector[Cell]): Column = kind match
    case ColumnKind.Int32 =>
      Int32Column.fromNullable(cells.map {
        case Cell.Int32(value) => Some(value)
        case Cell.Null => None
        case other => throw new IllegalArgumentException(s"group value $other is not an int")
      })
    case ColumnKind.Int64 =>
      Int64Column.fromNullable(cells.map {
        case Cell.Int64(value) => Some(value)
        case Cell.Null => None
        case other => throw new IllegalArgumentException(s"group value $other is not a long")
      })
    case ColumnKind.Float64 =>
      Float64Column.fromNullable(cells.map {
        case Cell.Float64(value) => Some(value)
        case Cell.Null => None
        case other => throw new IllegalArgumentException(s"group value $other is not a double")
      })
    case ColumnKind.Float32 =>
      Float32Column.fromNullable(cells.map {
        case Cell.Float32(value) => Some(value)
        case Cell.Null => None
        case other => throw new IllegalArgumentException(s"group value $other is not a float")
      })
    case ColumnKind.Utf8 =>
      DictUtf8Column.fromNullable(cells.map {
        case Cell.Utf8(value) => Some(value)
        case Cell.Null => None
        case other => throw new IllegalArgumentException(s"group value $other is not a string")
      })
    case ColumnKind.Decimal(precision, scale) =>
      val length = cells.size
      val values = new Array[Long](length)
      val present = new Array[Boolean](length)
      cells.zipWithIndex.foreach { (cell, row) =>
        cell match
          case Cell.Decimal(cellPrecision, cellScale, value)
              if cellPrecision == precision && cellScale == scale =>
            present(row) = true
            values(row) = value
          case Cell.Null => ()
          case other =>
            throw new IllegalArgumentException(s"group value $other is not a decimal")
      }
      DecimalColumn.of(
        precision,
        scale,
        values,
        Validity.pack(length, row => present(row)),
        length,
      )
    case other => throw new IllegalArgumentException(s"group column $other is not supported")
