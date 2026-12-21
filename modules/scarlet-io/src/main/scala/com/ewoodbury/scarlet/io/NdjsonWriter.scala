package com.ewoodbury.scarlet.io

import java.io.{BufferedWriter, OutputStream, OutputStreamWriter}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.{Cell, UuidRule, WideRow}

/**
 * Streaming NDJSON writer: the collection is collected in partition order and written one JSON
 * object per line through a buffered UTF-8 writer, so memory stays bounded while the file grows.
 *
 * Keys are the row's field names in order, escaped as JSON strings; a null writes `null`, which
 * reads back as a null. Decimals write their plain scaled number; `Float64` and `Float32` write
 * their shortest round-trip form, and a non-finite value is refused (JSON has no token for it).
 * DATE writes its `YYYY-MM-DD` string and TIMESTAMP its `YYYY-MM-DDTHH:MM:SS[.ffffff]` string, the
 * fraction only when non-zero; a year outside 0001..9999 has no text form and is refused. An empty
 * collection writes nothing.
 */
object NdjsonWriter:

  def write(
      collection: DistCollection[WideRow],
      path: Path,
  ): Unit =
    val out = Files.newOutputStream(path)
    try write(collection, out)
    finally out.close()

  /** Writes and flushes; `out` stays open — the caller owns it. */
  def write(
      collection: DistCollection[WideRow],
      out: OutputStream,
  ): Unit =
    val writer = new BufferedWriter(new OutputStreamWriter(out, StandardCharsets.UTF_8))
    collection.collect().zipWithIndex.foreach { (row, index) =>
      writer.write("{")
      row.fields.zip(row.cells).zipWithIndex.foreach { case ((field, cell), column) =>
        if column > 0 then writer.write(",")
        writer.write(TextCodec.jsonString(field.name))
        writer.write(":")
        writer.write(jsonCell(cell, index, column))
      }
      writer.write("}")
      writer.write("\n")
    }
    writer.flush()

  private def jsonCell(cell: Cell, row: Int, column: Int): String =
    cell match
      case Cell.Null => "null"
      case Cell.Int32(value) => value.toString
      case Cell.Int64(value) => value.toString
      case Cell.Bool(value) => value.toString
      case Cell.Float64(value) =>
        requireFinite(value, "Float64", row, column)
        value.toString
      case Cell.Float32(value) =>
        requireFinite(value, "Float32", row, column)
        value.toString
      case Cell.Utf8(value) => TextCodec.jsonString(value)
      case Cell.Decimal(_, scale, value) => NumberCodecs.decimalString(scale, value)
      case Cell.Date(days) =>
        TextCodec.jsonString(temporalText("Date", row, column)(TemporalCodec.dayText(days)))
      case Cell.Timestamp(micros) =>
        TextCodec.jsonString(
          temporalText("Timestamp", row, column)(TemporalCodec.microsText(micros)),
        )
      case Cell.Time(micros) =>
        TextCodec.jsonString(temporalText("Time", row, column)(TemporalCodec.timeText(micros)))
      case Cell.Binary(value) => TextCodec.jsonString(BinaryCodec.encode(value))
      case Cell.Uuid(msb, lsb) => TextCodec.jsonString(UuidRule.format(msb, lsb))

  private def temporalText(kind: String, row: Int, column: Int)(text: => String): String =
    try text
    catch
      case error: IllegalArgumentException =>
        throw new IllegalArgumentException(
          s"row ${row + 1}, column ${column + 1}: a $kind value has no JSON form: " +
            error.getMessage,
          error,
        )

  private def requireFinite(value: Double, kind: String, row: Int, column: Int): Unit =
    if value.isNaN || value.isInfinite then
      throw new IllegalArgumentException(
        s"row ${row + 1}, column ${column + 1}: a $kind value of $value has no JSON form",
      )

  private def requireFinite(value: Float, kind: String, row: Int, column: Int): Unit =
    if value.isNaN || value.isInfinite then
      throw new IllegalArgumentException(
        s"row ${row + 1}, column ${column + 1}: a $kind value of $value has no JSON form",
      )

end NdjsonWriter
