package com.ewoodbury.scarlet.io

import java.io.{BufferedWriter, OutputStream, OutputStreamWriter}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.{Cell, UuidRule, WideRow}

/**
 * Streaming CSV writer: the collection is collected in partition order and written record by
 * record through a buffered UTF-8 writer, so memory stays bounded while the file grows.
 *
 * Quoting is minimal and RFC 4180: a field is quoted only when it holds the delimiter, a quote, a
 * carriage return, or a line feed, and an embedded quote doubles. A null writes the empty field,
 * which reads back as a null. Decimals write their plain scaled string; `Float64` and `Float32`
 * write their shortest round-trip form, and a non-finite value is refused (CSV has no token for
 * it). DATE writes `YYYY-MM-DD` and TIMESTAMP `YYYY-MM-DDTHH:MM:SS[.ffffff]`, the fraction only
 * when non-zero; a year outside 0001..9999 has no text form and is refused. Rows end with LF. An
 * empty collection writes nothing, header included, because the schema is only known from the
 * rows.
 */
object CsvWriter:

  def write(
      collection: DistCollection[WideRow],
      path: Path,
      delimiter: Char = ',',
      includeHeader: Boolean = true,
  ): Unit =
    TextCodec.requireCsvDelimiter(delimiter)
    val out = Files.newOutputStream(path)
    try write(collection, out, delimiter, includeHeader)
    finally out.close()

  /**
   * Writes and flushes; `out` stays open — the caller owns it. The path form carries the defaults.
   */
  def write(
      collection: DistCollection[WideRow],
      out: OutputStream,
      delimiter: Char,
      includeHeader: Boolean,
  ): Unit =
    TextCodec.requireCsvDelimiter(delimiter)
    val writer = new BufferedWriter(new OutputStreamWriter(out, StandardCharsets.UTF_8))
    val rows = collection.collect()
    rows.headOption.foreach { first =>
      if includeHeader then
        writeLine(
          writer,
          first.fields.map(field => TextCodec.csvField(field.name, delimiter, absent = false)),
          delimiter,
        )
      rows.zipWithIndex.foreach { (row, index) =>
        writeLine(
          writer,
          row.cells.zipWithIndex.map { (cell, column) =>
            csvCell(cell, delimiter, index, column)
          },
          delimiter,
        )
      }
    }
    writer.flush()

  private def csvCell(
      cell: Cell,
      delimiter: Char,
      row: Int,
      column: Int,
  ): String =
    cell match
      case Cell.Null => ""
      case Cell.Int32(value) => value.toString
      case Cell.Int64(value) => value.toString
      case Cell.Bool(value) => value.toString
      case Cell.Float64(value) =>
        requireFinite(value, "Float64", row, column)
        value.toString
      case Cell.Float32(value) =>
        requireFinite(value, "Float32", row, column)
        value.toString
      case Cell.Utf8(value) => TextCodec.csvField(value, delimiter, absent = false)
      case Cell.Decimal(_, scale, value) => NumberCodecs.decimalString(scale, value)
      case Cell.Date(days) =>
        temporalText("Date", row, column)(TemporalCodec.dayText(days))
      case Cell.Timestamp(micros) =>
        temporalText("Timestamp", row, column)(TemporalCodec.microsText(micros))
      case Cell.Time(micros) =>
        temporalText("Time", row, column)(TemporalCodec.timeText(micros))
      case Cell.Binary(value) =>
        val text = BinaryCodec.encode(value)
        if text.isEmpty then "\"\"" else TextCodec.csvField(text, delimiter, absent = false)
      case Cell.Uuid(msb, lsb) =>
        TextCodec.csvField(UuidRule.format(msb, lsb), delimiter, absent = false)

  private def temporalText(kind: String, row: Int, column: Int)(text: => String): String =
    try text
    catch
      case error: IllegalArgumentException =>
        throw new IllegalArgumentException(
          s"row ${row + 1}, column ${column + 1}: a $kind value has no CSV form: " +
            error.getMessage,
          error,
        )

  private def requireFinite(value: Double, kind: String, row: Int, column: Int): Unit =
    if value.isNaN || value.isInfinite then
      throw new IllegalArgumentException(
        s"row ${row + 1}, column ${column + 1}: a $kind value of $value has no CSV form",
      )

  private def requireFinite(value: Float, kind: String, row: Int, column: Int): Unit =
    if value.isNaN || value.isInfinite then
      throw new IllegalArgumentException(
        s"row ${row + 1}, column ${column + 1}: a $kind value of $value has no CSV form",
      )

  private def writeLine(writer: BufferedWriter, fields: Seq[String], delimiter: Char): Unit =
    fields.zipWithIndex.foreach { (field, index) =>
      if index > 0 then writer.write(delimiter.toInt)
      writer.write(field)
    }
    writer.write("\n")

end CsvWriter
