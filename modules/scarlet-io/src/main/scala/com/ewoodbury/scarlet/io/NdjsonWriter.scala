package com.ewoodbury.scarlet.io

import java.io.{BufferedWriter, OutputStream}
import java.nio.file.{AtomicMoveNotSupportedException, Files, Path, StandardCopyOption}
import java.util.concurrent.atomic.AtomicLong

import scala.annotation.nowarn

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.EachRow
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.io.internal.{CellStyle, CellText, TextCodec, TextOutput}

/**
 * Streaming NDJSON writer: rows are written one at a time through a buffered UTF-8 writer, so the
 * writer holds only the current row while the file grows. A query that sorts, groups or joins has
 * its result in memory, as columns, before the first row is written. The path form writes to a
 * temporary sibling file and renames it into place only on success, so a failure partway leaves no
 * complete-looking file.
 *
 * Keys are the row's field names in order, escaped as JSON strings; a null writes `null`, which
 * reads back as a null. Decimals write their plain scaled number; `Float64` and `Float32` write
 * their shortest round-trip form, and a non-finite value is refused (JSON has no token for it).
 * DATE writes its `YYYY-MM-DD` string and TIMESTAMP its `YYYY-MM-DDTHH:MM:SS[.ffffff]` string, the
 * fraction only when non-zero; a year outside 0001..9999 has no text form and is refused. An empty
 * collection writes nothing.
 */
object NdjsonWriter:

  @nowarn("id=E235") // Must clean up the temp file even on OOM before rethrowing.
  def write(
      collection: Dataset[Row],
      path: Path,
  ): Unit =
    val temp = Files.createTempFile(tempDirectory(path), path.getFileName.toString + ".", ".tmp")
    try
      TextOutput.withPath(temp)(out => write(collection, out))
      moveIntoPlace(temp, path)
    catch
      case error: Throwable =>
        try Files.deleteIfExists(temp)
        catch case _: Exception => ()
        throw error

  /** Writes and flushes; `out` stays open — the caller owns it. */
  def write(
      collection: Dataset[Row],
      out: OutputStream,
  ): Unit =
    val writer = TextOutput.buffered(out)
    val style = CellStyle(
      nullText = "null",
      plain = identity,
      text = TextCodec.jsonString,
      temporal = TextCodec.jsonString,
      binary = TextCodec.jsonString,
      uuid = TextCodec.jsonString,
    )
    val index = new AtomicLong(0L)
    EachRow.of(collection)(row => writeRow(writer, row, index.getAndIncrement().toInt, style))
    writer.flush()

  private def writeRow(writer: BufferedWriter, row: Row, index: Int, style: CellStyle): Unit =
    writer.write("{")
    row.fields.zip(row.cells).zipWithIndex.foreach { case ((field, cell), column) =>
      if column > 0 then writer.write(",")
      writer.write(TextCodec.jsonString(field.name))
      writer.write(":")
      writer.write(CellText.format(cell, index, column, style, "JSON"))
    }
    writer.write("}")
    writer.write("\n")

  private def tempDirectory(path: Path): Path =
    path.toAbsolutePath.getParent

  private def moveIntoPlace(temp: Path, path: Path): Unit =
    try
      val _ = Files.move(temp, path, StandardCopyOption.ATOMIC_MOVE)
    catch
      case _: AtomicMoveNotSupportedException =>
        val _ = Files.move(temp, path, StandardCopyOption.REPLACE_EXISTING)

end NdjsonWriter
