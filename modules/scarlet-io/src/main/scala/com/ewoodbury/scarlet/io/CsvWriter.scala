package com.ewoodbury.scarlet.io

import java.io.{BufferedWriter, OutputStream}
import java.nio.file.{AtomicMoveNotSupportedException, Files, Path, StandardCopyOption}

import scala.annotation.nowarn

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.io.internal.{CellStyle, CellText, TextCodec, TextOutput}

/**
 * Streaming CSV writer: rows are written one at a time through a buffered UTF-8 writer, so the
 * writer holds only the current row while the file grows. The path form writes to a temporary
 * sibling file and renames it into place only on success, so a failure partway leaves no
 * complete-looking file.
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

  @nowarn("id=E235") // Must clean up the temp file even on OOM before rethrowing.
  def write(
      collection: Dataset[Row],
      path: Path,
      delimiter: Char = ',',
      includeHeader: Boolean = true,
  ): Unit =
    TextCodec.requireCsvDelimiter(delimiter)
    val temp = Files.createTempFile(tempDirectory(path), path.getFileName.toString + ".", ".tmp")
    try
      TextOutput.withPath(temp)(out => write(collection, out, delimiter, includeHeader))
      moveIntoPlace(temp, path)
    catch
      case error: Throwable =>
        try Files.deleteIfExists(temp)
        catch case _: Exception => ()
        throw error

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
    val writer = TextOutput.buffered(out)
    val quote = (value: String) => TextCodec.csvField(value, delimiter)
    val style = CellStyle(
      nullText = "",
      plain = quote,
      text = quote,
      temporal = quote,
      binary = text => if text.isEmpty then "\"\"" else quote(text),
      uuid = quote,
    )
    writeRows(
      writer,
      collection.collect().iterator,
      0,
      headerWritten = false,
      includeHeader,
      delimiter,
      quote,
      style,
    )
    writer.flush()

  private def writeRows(
      writer: BufferedWriter,
      rows: Iterator[Row],
      index: Int,
      headerWritten: Boolean,
      includeHeader: Boolean,
      delimiter: Char,
      quote: String => String,
      style: CellStyle,
  ): Unit =
    if rows.hasNext then
      val row = rows.next()
      if !headerWritten && includeHeader then
        writeLine(writer, row.fields.map(field => quote(field.name)), delimiter)
      writeLine(
        writer,
        row.cells.zipWithIndex.map { (cell, column) =>
          CellText.format(cell, index, column, style, "CSV")
        },
        delimiter,
      )
      writeRows(
        writer,
        rows,
        index + 1,
        headerWritten = true,
        includeHeader,
        delimiter,
        quote,
        style,
      )

  private def tempDirectory(path: Path): Path =
    path.toAbsolutePath.getParent

  private def moveIntoPlace(temp: Path, path: Path): Unit =
    try
      val _ = Files.move(temp, path, StandardCopyOption.ATOMIC_MOVE)
    catch
      case _: AtomicMoveNotSupportedException =>
        val _ = Files.move(temp, path, StandardCopyOption.REPLACE_EXISTING)

  private def writeLine(writer: BufferedWriter, fields: Seq[String], delimiter: Char): Unit =
    fields.zipWithIndex.foreach { (field, index) =>
      if index > 0 then writer.write(delimiter.toInt)
      writer.write(field)
    }
    writer.write("\n")

end CsvWriter
