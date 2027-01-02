package com.ewoodbury.scarlet.parquet

import java.nio.file.Path

import com.ewoodbury.scarlet.api.internal.ColumnPlans
import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.parquet.internal.*

/**
 * The Parquet file reader. `read` materializes the whole file into a `Dataset[Row]`; `batches`
 * yields one column batch per row group, so memory stays bounded by the largest row group.
 *
 * The reader maps a file's flat schema onto the declared
 * [[com.ewoodbury.scarlet.core.ColumnField]] schema positionally: column count, names, and kinds
 * must agree, decimals down to precision and scale. It reads files compressed with UNCOMPRESSED,
 * SNAPPY, GZIP, or ZSTD, with PLAIN, PLAIN_DICTIONARY, or RLE_DICTIONARY values and v1 and v2 data
 * pages; other codecs, dictionary-encoded files with other encodings, TIMESTAMP(NANOS),
 * TIME(NANOS), and INT96 columns are refused by name. A bare BYTE_ARRAY leaf reads as Binary and a
 * FIXED_LEN_BYTE_ARRAY(16) leaf reads as Uuid whether bare or annotated with the logical UUID
 * type, with other bare FIXED lengths refused. A DATE leaf reads as days since 1970-01-01 and a
 * TIMESTAMP leaf as micros, MILLIS scaling by an exact x1000. An optional [[RowGroupFilter]] skips
 * row groups whose statistics prove they hold no matching rows, which never changes the result — a
 * group is read whenever the file does not prove it empty.
 */
object ParquetReader:

  def read(
      path: Path,
      schema: Vector[ColumnField],
      projection: Option[Vector[String]] = None,
      filter: Option[RowGroupFilter] = None,
  ): Dataset[Row] =
    ParquetReaderInternal.readPartitioned(path, schema, 1, projection, filter)

  /**
   * A lazy [[com.ewoodbury.scarlet.core.TableSource]] over `path`. Each scan opens the file, reads
   * one row group at a time, and the cursor closes it. `projection` and `limit` are honored. The
   * file needs no dependency beyond the ones `batches` already uses.
   */
  def source(path: Path, fields: Vector[ColumnField]): TableSource =
    new ParquetReaderInternal.ParquetTable(path, fields)

  /**
   * A lazy source over the Parquet file at `path`, or over all files below it that end in
   * `.parquet` when it is a folder. The schema comes from the files.
   *
   * The files are sorted by their path, names that start with `_` or `.` are skipped, and all must
   * have the same column names and kinds, in any order. The list of files is made once, here: a
   * file that is gone when a query runs fails that query, and a new file needs a new source.
   */
  def source(path: Path): TableSource = ParquetDiscovery.table(path)

  /** [[source]] over these files, in this order. */
  def source(paths: Seq[Path]): TableSource = ParquetDiscovery.table(paths.toVector)

  /** The columns of the file or the folder at `path`. Reads footers and no data. */
  def schema(path: Path): Vector[ColumnField] = ParquetDiscovery.schema(path)

  /** Opens `path` for chunked reads; one column batch per row group, in file order. */
  def batches(
      path: Path,
      schema: Vector[ColumnField],
      projection: Option[Vector[String]] = None,
  ): Iterator[Vector[Column]] & AutoCloseable =
    ColumnPlans.batches(ParquetReaderInternal.openBatches(path, schema, projection))

end ParquetReader
