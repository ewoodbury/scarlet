package com.ewoodbury.scarlet.javaapi.parquet

import java.nio.file.Path

import com.ewoodbury.scarlet.javaapi.internal.{ColumnsHandles, TableHandles}
import com.ewoodbury.scarlet.javaapi.{Columns, Table}
import com.ewoodbury.scarlet.parquet.{ParquetCompression, ParquetReader, ParquetWriter}

/**
 * Parquet for Java hosts. A read uses one partition. The default write is uncompressed. An empty
 * table cannot be written: the file's schema comes from its first row.
 */
object Parquet:

  /** Reads a Parquet file whose columns match `columns` in order. */
  def read(path: Path, columns: Columns): Table =
    new Table(
      ParquetReader.read(path, ColumnsHandles.fields(columns)),
      ColumnsHandles.fields(columns),
    )

  /** Writes `table` uncompressed. */
  def write(table: Table, path: Path): Unit =
    ParquetWriter.write(TableHandles.collection(table), path)

  /** Writes `table` with `compression` on each data page. */
  def write(table: Table, path: Path, compression: Compression): Unit =
    ParquetWriter.write(TableHandles.collection(table), path, compression = codec(compression))

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def codec(compression: Compression): ParquetCompression =
    if compression == null then throw new IllegalArgumentException("compression must not be null")
    else
      compression match
        case Compression.Uncompressed => ParquetCompression.Uncompressed
        case Compression.Snappy => ParquetCompression.Snappy
        case Compression.Zstd => ParquetCompression.Zstd
