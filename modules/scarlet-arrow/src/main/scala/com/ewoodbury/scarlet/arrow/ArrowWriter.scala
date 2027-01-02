package com.ewoodbury.scarlet.arrow

import java.nio.file.Path

import com.ewoodbury.scarlet.arrow.internal.ArrowWriterInternal
import com.ewoodbury.scarlet.core.ColumnField
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * The Arrow IPC writer. `writeStream` writes the IPC stream format; `writeFile` writes the IPC
 * file format (Feather v2), with a footer carrying block offsets.
 *
 * Both take the declared schema and one `Vector[WideInput]` per record batch. The writer covers
 * every type the reader reads: primitives, validity, UTF-8 (dictionary-encoded when every batch
 * shares a smaller dictionary), binary, UUID as fixed binary 16, dates, timestamps and times as
 * microseconds, and decimals up to 18 digits. Nested kinds and decimals over 18 digits are refused
 * by name.
 */
object ArrowWriter:

  def writeStream(
      path: Path,
      schema: Vector[ColumnField],
      batches: Vector[Vector[WideInput]],
  ): Unit =
    ArrowWriterInternal.writeStream(path, schema, batches)

  def writeFile(
      path: Path,
      schema: Vector[ColumnField],
      batches: Vector[Vector[WideInput]],
  ): Unit =
    ArrowWriterInternal.writeFile(path, schema, batches)
