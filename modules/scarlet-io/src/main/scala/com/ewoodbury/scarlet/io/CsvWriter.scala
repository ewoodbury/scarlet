package com.ewoodbury.scarlet.io

import java.io.{BufferedWriter, OutputStream, OutputStreamWriter}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.io.internal.{CellStyle, CellText, TextCodec}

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
      collection: Dataset[Row],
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
      collection: Dataset[Row],
      out: OutputStream,
      delimiter: Char,
      includeHeader: Boolean,
  ): Unit =
    TextCodec.requireCsvDelimiter(delimiter)
    val writer = new BufferedWriter(new OutputStreamWriter(out, StandardCharsets.UTF_8))
    val rows = collection.collect()
    val quote = (value: String) => TextCodec.csvField(value, delimiter, absent = false)
    val style = CellStyle(
      nullText = "",
      plain = quote,
      text = quote,
      temporal = quote,
      binary = text => if text.isEmpty then "\"\"" else quote(text),
      uuid = quote,
    )
    rows.headOption.foreach { first =>
      if includeHeader then
        writeLine(writer, first.fields.map(field => quote(field.name)), delimiter)
      rows.zipWithIndex.foreach { (row, index) =>
        writeLine(
          writer,
          row.cells.zipWithIndex.map { (cell, column) =>
            CellText.format(cell, index, column, style, "CSV")
          },
          delimiter,
        )
      }
    }
    writer.flush()

  private def writeLine(writer: BufferedWriter, fields: Seq[String], delimiter: Char): Unit =
    fields.zipWithIndex.foreach { (field, index) =>
      if index > 0 then writer.write(delimiter.toInt)
      writer.write(field)
    }
    writer.write("\n")

end CsvWriter
