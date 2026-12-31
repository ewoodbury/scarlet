package com.ewoodbury.scarlet.io.internal

import com.ewoodbury.scarlet.core.Cell
import com.ewoodbury.scarlet.core.internal.{ScarletFailure, UuidRule}

/** How one text writer renders a cell's text and error context. */
private[io] final case class CellStyle(
    nullText: String,
    plain: String => String,
    text: String => String,
    temporal: String => String,
    binary: String => String,
    uuid: String => String,
)

/** Shared cell-to-text formatting for the CSV and NDJSON writers. */
private[io] object CellText:

  def format(cell: Cell, row: Int, column: Int, style: CellStyle, formatName: String): String =
    cell match
      case Cell.Null => style.nullText
      case Cell.Int32(value) => style.plain(value.toString)
      case Cell.Int64(value) => style.plain(value.toString)
      case Cell.Bool(value) => style.plain(value.toString)
      case Cell.Float64(value) =>
        requireFinite(value, "Float64", row, column, formatName)
        style.plain(value.toString)
      case Cell.Float32(value) =>
        requireFinite(value.toDouble, "Float32", row, column, formatName)
        style.plain(value.toString)
      case Cell.Utf8(value) => style.text(value)
      case Cell.Decimal(_, scale, value) =>
        style.plain(NumberCodecs.decimalString(scale, value))
      case Cell.WideDecimal(_, scale, value) =>
        style.plain(new java.math.BigDecimal(value, scale).toPlainString)
      case Cell.Date(days) =>
        style.temporal(temporalText("Date", row, column, formatName)(TemporalCodec.dayText(days)))
      case Cell.Timestamp(micros) =>
        style.temporal(
          temporalText("Timestamp", row, column, formatName)(TemporalCodec.microsText(micros)),
        )
      case Cell.Time(micros) =>
        style.temporal(
          temporalText("Time", row, column, formatName)(TemporalCodec.timeText(micros)),
        )
      case Cell.Binary(value) => style.binary(BinaryCodec.encode(value))
      case Cell.Uuid(msb, lsb) => style.uuid(UuidRule.format(msb, lsb))
      case Cell.Struct(_) => nested("struct", row, column, formatName)
      case Cell.List(_) => nested("list", row, column, formatName)
      case Cell.Map(_) => nested("map", row, column, formatName)

  private def nested(kind: String, row: Int, column: Int, formatName: String): Nothing =
    throw ScarletFailure.unsupported(
      s"row ${row + 1}, column ${column + 1}: writing a $kind as $formatName is not supported",
    )

  private def temporalText(
      kind: String,
      row: Int,
      column: Int,
      formatName: String,
  )(text: => String): String =
    try text
    catch
      case error: IllegalArgumentException =>
        throw ScarletFailure.user(
          s"row ${row + 1}, column ${column + 1}: a $kind value has no $formatName form: " +
            error.getMessage,
          error,
        )

  private def requireFinite(
      value: Double,
      kind: String,
      row: Int,
      column: Int,
      formatName: String,
  ): Unit =
    if value.isNaN || value.isInfinite then
      throw ScarletFailure.user(
        s"row ${row + 1}, column ${column + 1}: a $kind value of $value has no $formatName form",
      )
