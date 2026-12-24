package com.ewoodbury.scarlet.io

import java.io.{BufferedWriter, OutputStream, OutputStreamWriter}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.io.internal.{CellStyle, CellText, TextCodec}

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
      collection: Dataset[Row],
      path: Path,
  ): Unit =
    val out = Files.newOutputStream(path)
    try write(collection, out)
    finally out.close()

  /** Writes and flushes; `out` stays open — the caller owns it. */
  def write(
      collection: Dataset[Row],
      out: OutputStream,
  ): Unit =
    val writer = new BufferedWriter(new OutputStreamWriter(out, StandardCharsets.UTF_8))
    val style = CellStyle(
      nullText = "null",
      plain = identity,
      text = TextCodec.jsonString,
      temporal = TextCodec.jsonString,
      binary = TextCodec.jsonString,
      uuid = TextCodec.jsonString,
    )
    collection.collect().zipWithIndex.foreach { (row, index) =>
      writer.write("{")
      row.fields.zip(row.cells).zipWithIndex.foreach { case ((field, cell), column) =>
        if column > 0 then writer.write(",")
        writer.write(TextCodec.jsonString(field.name))
        writer.write(":")
        writer.write(CellText.format(cell, index, column, style, "JSON"))
      }
      writer.write("}")
      writer.write("\n")
    }
    writer.flush()

end NdjsonWriter
