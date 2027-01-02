package com.ewoodbury.scarlet.arrow

import java.nio.file.Path

import com.ewoodbury.scarlet.api.internal.ColumnPlans
import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.arrow.internal.*
import com.ewoodbury.scarlet.core.{ColumnField, Row}

/**
 * The Arrow IPC reader. `read` materializes the whole file into a `Dataset[Row]`; `batches` yields
 * one column batch per record batch.
 *
 * The reader maps the file's schema onto the declared [[com.ewoodbury.scarlet.core.ColumnField]]
 * schema positionally: column count, names, and kinds must agree. It reads the IPC stream format
 * and the IPC file format (Feather v2), dictionary-encoded UTF-8, timestamps in
 * seconds/milliseconds/microseconds, and decimals up to 18 digits. Nested types, timestamps with a
 * zone or in nanoseconds, unsigned integers, and delta dictionary batches are refused by name;
 * truncated or corrupt input fails with a named error, never a raw exception.
 */
object ArrowReader:

  def read(path: Path, schema: Vector[ColumnField]): Dataset[Row] =
    ArrowReaderInternal.read(path, schema)

  /** The columns of the file, from its first Schema message. */
  def schema(path: Path): Vector[ColumnField] =
    ArrowReaderInternal
      .schemaOf(ArrowReaderInternal.open(path))
      .map(field => ColumnField(field.name, ArrowReaderInternal.kindOf(field)))

  /** Opens `path` for chunked reads; one column batch per record batch, in file order. */
  def batches(path: Path, schema: Vector[ColumnField]): Iterator[Vector[Column]] & AutoCloseable =
    val decoded = ArrowReaderInternal.rowBatches(ArrowReaderInternal.open(path), schema).iterator
    ColumnPlans.batches(
      new Iterator[Vector[com.ewoodbury.scarlet.core.internal.WideInput]] with AutoCloseable:
        def hasNext: Boolean = decoded.hasNext
        def next(): Vector[com.ewoodbury.scarlet.core.internal.WideInput] = decoded.next()
        def close(): Unit = (),
    )
