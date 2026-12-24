package com.ewoodbury.scarlet.io

import java.io.{BufferedReader, InputStream, InputStreamReader}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}

import com.ewoodbury.scarlet.api.internal.{ColumnPlans, DatasetPlans}
import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.internal.BatchCursor
import com.ewoodbury.scarlet.core.{ColumnField, Row, TableSource, WideInput}
import com.ewoodbury.scarlet.io.internal.{
  Closeables,
  NdjsonBatches,
  NdjsonParser,
  NdjsonSchema,
  StreamTableSource,
}

/**
 * Streaming NDJSON reader: one JSON object per line, parsed straight into typed column arrays, no
 * dependency beyond the JDK.
 *
 *   - `read` materializes the file's rows into a `Dataset[Row]` in one partition; a projection
 *     keeps its own column order.
 *   - `batches` is the larger-than-heap path: an `AutoCloseable` iterator of column chunks holding
 *     at most `chunkRows` records each.
 *
 * The schema is explicit; there is no header and no inference. A missing key or a JSON `null` is a
 * null; a nested object or array under a projected key is refused with a clear message; unknown
 * keys are ignored. Blank lines are skipped; every other line must be exactly one JSON object. The
 * stream is closed when the read finishes or fails; the batch iterator also closes itself at the
 * end of the stream and on `close`.
 */
object NdjsonReader:

  def read(
      path: Path,
      schema: Vector[ColumnField],
      projection: Option[Vector[String]] = None,
  ): Dataset[Row] =
    readPartitioned(path, schema, 1, projection)

  /** Like the path [[read]] for a stream: one partition and every column. Closes `in`. */
  def read(in: InputStream, schema: Vector[ColumnField]): Dataset[Row] =
    read(in, schema, None)

  /** Reads `in` to the end and closes it. The path form above carries the defaults. */
  def read(
      in: InputStream,
      schema: Vector[ColumnField],
      projection: Option[Vector[String]],
  ): Dataset[Row] =
    readPartitioned(in, schema, 1, projection)

  /** Internal multi-partition path read; public reads always produce one partition. */
  private[io] def readPartitioned(
      path: Path,
      schema: Vector[ColumnField],
      numPartitions: Int,
      projection: Option[Vector[String]] = None,
  ): Dataset[Row] =
    readPartitioned(Files.newInputStream(path), schema, numPartitions, projection)

  /** Internal multi-partition stream read; public reads always produce one partition. */
  private[io] def readPartitioned(
      in: InputStream,
      schema: Vector[ColumnField],
      numPartitions: Int,
      projection: Option[Vector[String]],
  ): Dataset[Row] =
    val plan =
      try
        require(numPartitions >= 1, s"numPartitions $numPartitions must be positive")
        NdjsonSchema.plan(schema, projection)
      catch case error => Closeables.closeAfterFailure(in, error)
    val parser = new NdjsonParser(schema, plan.builders)
    readWith(open(in), parser, plan, numPartitions)

  private def readWith(
      reader: BufferedReader,
      parser: NdjsonParser,
      plan: NdjsonSchema.Plan,
      numPartitions: Int,
  ): Dataset[Row] =
    try
      Iterator
        .continually(reader.readLine())
        .takeWhile(_ != null)
        .zipWithIndex
        .foreach { (next, index) =>
          if next.trim.nonEmpty then parser.parse(next, index + 1)
        }
      DatasetPlans.ofColumns(inputsOf(plan), numPartitions)
    finally reader.close()

  def batches(
      path: Path,
      schema: Vector[ColumnField],
      chunkRows: Int = 4096,
      projection: Option[Vector[String]] = None,
  ): Iterator[Vector[Column]] & AutoCloseable =
    batches(Files.newInputStream(path), schema, chunkRows, projection)

  /**
   * Opens `in` for chunked reads; the iterator closes it at the end of the stream or on `close`.
   */
  def batches(
      in: InputStream,
      schema: Vector[ColumnField],
      chunkRows: Int,
      projection: Option[Vector[String]],
  ): Iterator[Vector[Column]] & AutoCloseable =
    ColumnPlans.batches(openBatches(in, schema, chunkRows, projection))

  private[io] def openBatches(
      in: InputStream,
      schema: Vector[ColumnField],
      chunkRows: Int,
      projection: Option[Vector[String]],
  ): NdjsonBatches =
    val plan =
      try
        require(chunkRows >= 1, s"chunkRows $chunkRows must be positive")
        NdjsonSchema.plan(schema, projection)
      catch case error => Closeables.closeAfterFailure(in, error)
    val parser = new NdjsonParser(schema, plan.builders)
    new NdjsonBatches(open(in), parser, plan, chunkRows)

  private def open(in: InputStream): BufferedReader =
    val reader = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8))
    // One leading UTF-8 BOM is stripped, matching CsvScanner's byte-level BOM skip; a BOM
    // elsewhere stays data. mark/reset puts a non-BOM first character back.
    reader.mark(2)
    val first = reader.read()
    if first != -1 && first != '\uFEFF' then reader.reset()
    reader

  private[io] def inputsOf(plan: NdjsonSchema.Plan): Vector[WideInput] =
    plan.order.map { index =>
      plan.builders(index) match
        case Some(builder) => builder.input
        case None => throw new IllegalStateException("a projected column has no builder")
    }

  /**
   * A lazy [[com.ewoodbury.scarlet.core.TableSource]] over `path`. The file opens on `scan`, one
   * chunk at a time, and the cursor closes it. `projection` and `limit` are honored.
   */
  def source(
      path: Path,
      schema: Vector[ColumnField],
      chunkRows: Int = 4096,
  ): TableSource =
    source(() => Files.newInputStream(path), schema, chunkRows)

  /** Like [[source]] for a path, but each scan calls `open` for a fresh stream. */
  def source(
      open: () => InputStream,
      schema: Vector[ColumnField],
      chunkRows: Int,
  ): TableSource =
    new StreamTableSource(
      schema,
      open,
      (in, projection, limit) =>
        BatchCursor.fromInputs(openBatches(in, schema, chunkRows, projection), limit),
    )

end NdjsonReader
