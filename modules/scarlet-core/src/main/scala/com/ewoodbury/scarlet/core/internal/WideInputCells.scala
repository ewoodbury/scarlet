package com.ewoodbury.scarlet.core.internal

import scala.reflect.ClassTag

import com.ewoodbury.scarlet.core.*

/**
 * Building `WideInput` columns from `Cell` vectors and from batch typed arrays. These sit beside
 * the builders in `WideInput`, which forwards `ofCells` and `fromBatch` here.
 */
private[scarlet] object WideInputCells:

  /** A column of `cells` of `field`'s kind; a null cell is absent, any other kind refuses. */
  def ofCells(field: ColumnField, cells: Vector[Cell]): WideInput =
    val present = Array.ofDim[Boolean](cells.length)
    def fill[A: ClassTag](read: Cell => Option[A], empty: A): Array[A] =
      val values = new Array[A](cells.length)
      cells.iterator.zipWithIndex.foreach { (cell, row) =>
        read(cell) match
          case Some(value) =>
            present(row) = true
            values(row) = value
          case None =>
            cell match
              case Cell.Null => values(row) = empty
              case other => refuse(field, other)
      }
      values

    field.kind match
      case ColumnKind.Unsupported(reason) => UnsupportedColumn.refuse(reason)
      case kind: ColumnKind.Nested => WideInput.of(WideNested.ofCells(field, kind, cells))
      case ColumnKind.Int32 =>
        WideInput.nullableInts(field.name, fill(intCell, 0), present)
      case ColumnKind.Int64 =>
        WideInput.nullableLongs(field.name, fill(longCell, 0L), present)
      case ColumnKind.Float64 =>
        WideInput.nullableDoubles(field.name, fill(doubleCell, 0.0), present)
      case ColumnKind.Float32 =>
        WideInput.nullableFloats(field.name, fill(floatCell, 0.0f), present)
      case ColumnKind.Bool =>
        WideInput.nullableBools(field.name, fill(boolCell, false), present)
      case ColumnKind.Utf8 =>
        WideInput.nullableStrings(field.name, fill(textCell, ""), present)
      case ColumnKind.Decimal(precision, scale) =>
        val wide = precision > DecimalRules.MaxPrecision || cells.exists {
          case _: Cell.WideDecimal => true
          case _ => false
        }
        if !wide then
          WideInput.nullableDecimals(field.name, precision, scale, fill(decimalCell, 0L), present)
        else
          val highs = new Array[Long](cells.length)
          val lows = new Array[Long](cells.length)
          cells.iterator.zipWithIndex.foreach { (cell, row) =>
            cell match
              case Cell.Decimal(_, _, value) =>
                present(row) = true
                highs(row) = value >> 63
                lows(row) = value
              case Cell.WideDecimal(_, _, value) =>
                val checked = Decimal38.checked(value, precision)
                present(row) = true
                highs(row) = Decimal38.highOf(checked)
                lows(row) = checked.longValue
              case Cell.Null => ()
              case other => refuse(field, other)
          }
          WideInput.ownedWideDecimals(field.name, precision, scale, highs, lows, present)
      case ColumnKind.Date =>
        WideInput.nullableDates(field.name, fill(dateCell, 0), present)
      case ColumnKind.Timestamp =>
        WideInput.nullableTimestamps(field.name, fill(timestampCell, 0L), present)
      case ColumnKind.Time =>
        WideInput.nullableTimes(field.name, fill(timeCell, 0L), present)
      case ColumnKind.Binary =>
        WideInput.nullableBinaries(field.name, fill(binaryCell, BinaryBytes.empty), present)
      case ColumnKind.Uuid =>
        val msbs = new Array[Long](cells.length)
        val lssbs = new Array[Long](cells.length)
        cells.iterator.zipWithIndex.foreach { (cell, row) =>
          cell match
            case Cell.Uuid(msb, lsb) =>
              present(row) = true
              msbs(row) = msb
              lssbs(row) = lsb
            case Cell.Null => ()
            case other => refuse(field, other)
        }
        WideInput.nullableUuids(field.name, msbs, lssbs, present)

  /**
   * Builds `field`'s column straight from a batch's typed arrays and presence array, with no
   * per-cell `Cell` allocation. Returns `None` when the ordinal is outside the batch, the kind
   * differs, or any array length differs from the batch length, so the caller can fall back to the
   * `ofCells` path. The `nullable*` builders copy the arrays, so the batch keeps ownership of its
   * storage. Absent rows keep the batch's placeholder values, which downstream readers ignore;
   * string and binary placeholders are replaced so the builders' non-null contract holds exactly
   * as the cell path's empty placeholders did.
   */
  private[scarlet] def fromBatch(
      field: ColumnField,
      batch: ColumnarBatch,
      ordinal: Int,
  ): Option[WideInput] =
    batch.fields.lift(ordinal) match
      case Some(found) if found.kind == field.kind =>
        def column[A](
            values: Array[A],
            present: Array[Boolean],
        )(build: Array[A] => WideInput): Option[WideInput] =
          if present.length == batch.length && values.length == batch.length then
            Some(build(values))
          else None
        BatchAccess.column(batch, ordinal) match
          case source: WideInt32 =>
            val present = source.present
            column(source.values, present)(values =>
              WideInput.nullableInts(field.name, values, present),
            )
          case source: WideInt64 =>
            val present = source.present
            field.kind match
              case ColumnKind.Decimal(precision, scale) =>
                column(source.values, present)(values =>
                  WideInput.nullableDecimals(field.name, precision, scale, values, present),
                )
              case _ =>
                column(source.values, present)(values =>
                  WideInput.nullableLongs(field.name, values, present),
                )
          case source: WideInt128 =>
            field.kind match
              case ColumnKind.Decimal(precision, scale) =>
                Some(
                  WideInput.ownedWideDecimals(
                    field.name,
                    precision,
                    scale,
                    source.highs.clone(),
                    source.lows.clone(),
                    source.present.clone(),
                  ),
                )
              case _ => None
          case source: WideFloat64 =>
            val present = source.present
            column(source.values, present)(values =>
              WideInput.nullableDoubles(field.name, values, present),
            )
          case source: WideFloat32 =>
            val present = source.present
            column(source.values, present)(values =>
              WideInput.nullableFloats(field.name, values, present),
            )
          case source: WideBool =>
            val present = source.present
            column(source.values, present)(values =>
              WideInput.nullableBools(field.name, values, present),
            )
          case source: WideUtf8 =>
            source.coded match
              case Some(view)
                  if source.values.length != view.codes.length &&
                    source.length == batch.length &&
                    source.present.length == batch.length =>
                Some(
                  WideInput.codedText(
                    field.name,
                    view,
                    source.values,
                    source.present,
                    source.fullyPresent,
                  ),
                )
              case _ =>
                val present = source.present
                column(source.values, present) { values =>
                  val cleaned =
                    Array.tabulate(values.length)(row => if present(row) then values(row) else "")
                  WideInput.ownedNullableStrings(field.name, cleaned, present.clone())
                }
          case source: WideDate =>
            val present = source.present
            column(source.values, present)(values =>
              WideInput.nullableDates(field.name, values, present),
            )
          case source: WideTimestamp =>
            val present = source.present
            column(source.values, present)(values =>
              WideInput.nullableTimestamps(field.name, values, present),
            )
          case source: WideTime =>
            val present = source.present
            column(source.values, present)(values =>
              WideInput.nullableTimes(field.name, values, present),
            )
          case source: WideBinary =>
            val present = source.present
            column(source.values, present) { values =>
              val cleaned = Array.tabulate(values.length) { row =>
                if present(row) then values(row) else BinaryBytes.empty
              }
              WideInputChecks.requireLength(field.name, cleaned.length, present.length)
              WideInputChecks.requireNoNull(field.name, cleaned)
              WideInput.binaryInput(field.name, cleaned, present.clone())
            }
          case source: WideNested =>
            Some(WideInput.of(source.renamed(field.name)))
          case source: WideUuid =>
            val present = source.present
            if source.msbs.length == batch.length && source.lssbs.length == batch.length then
              Some(WideInput.nullableUuids(field.name, source.msbs, source.lssbs, present))
            else None
      case _ => None

  private def intCell(cell: Cell): Option[Int] = cell match
    case Cell.Int32(value) => Some(value)
    case _ => None

  private def longCell(cell: Cell): Option[Long] = cell match
    case Cell.Int64(value) => Some(value)
    case _ => None

  private def doubleCell(cell: Cell): Option[Double] = cell match
    case Cell.Float64(value) => Some(value)
    case _ => None

  private def floatCell(cell: Cell): Option[Float] = cell match
    case Cell.Float32(value) => Some(value)
    case _ => None

  private def boolCell(cell: Cell): Option[Boolean] = cell match
    case Cell.Bool(value) => Some(value)
    case _ => None

  private def textCell(cell: Cell): Option[String] = cell match
    case Cell.Utf8(value) => Some(value)
    case _ => None

  private def decimalCell(cell: Cell): Option[Long] = cell match
    case Cell.Decimal(_, _, value) => Some(value)
    case _ => None

  private def dateCell(cell: Cell): Option[Int] = cell match
    case Cell.Date(days) => Some(days)
    case _ => None

  private def timestampCell(cell: Cell): Option[Long] = cell match
    case Cell.Timestamp(micros) => Some(micros)
    case _ => None

  private def timeCell(cell: Cell): Option[Long] = cell match
    case Cell.Time(micros) => Some(micros)
    case _ => None

  private def binaryCell(cell: Cell): Option[BinaryBytes] = cell match
    case Cell.Binary(value) => Some(value)
    case _ => None

  private def refuse(field: ColumnField, cell: Cell): Nothing =
    throw new IllegalArgumentException(s"${field.name} is $cell, expected ${field.kind}")

end WideInputCells
