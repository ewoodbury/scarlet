package com.ewoodbury.scarlet.io

import java.io.InputStream
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}

import com.ewoodbury.scarlet.api.internal.{ColumnPlans, DatasetPlans}
import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.internal.{BatchCursor, ScarletFailure}
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind, Row, TableSource}
import com.ewoodbury.scarlet.io.internal.*

/**
 * Streaming CSV reader: chunked reads straight into typed column arrays, RFC 4180 quoting, no
 * dependency beyond the JDK.
 *
 *   - `read` materializes the file's columns into a `Dataset[Row]` in one partition (a file source
 *     is built when the collection is built; a lazy file scan is out of scope).
 *   - `batches` is the larger-than-heap path: an `AutoCloseable` iterator of column chunks that
 *     holds at most `chunkRows` rows plus the parse buffers.
 *   - `infer` reads the header record for names and samples up to `sampleRows` data records to
 *     guess each column's kind. The rule, per column over the non-empty sample values: all parse
 *     as `Int32` -> `Int32`; else all as `Int64` -> `Int64`; else all `true`/`false` -> `Bool`;
 *     else all a strict number shape -> `Float64`; else `Utf8`. A column with no present value is
 *     `Utf8`. Inference never produces `Float32`, `Decimal`, `Date`, `Timestamp`, or `Time`; pass
 *     an explicit schema for those.
 *
 * An empty field is a null for every kind. A malformed value throws an `IllegalArgumentException`
 * naming the record and the column. The stream passed to any entry point is closed when the read
 * finishes or fails; the batch iterator also closes itself at the end of the stream and on
 * `close`. Numbers parse from the byte buffer; `Float64` and `Float32` values allocate one string
 * per value for the JDK parser, which is the clean boundary for a strict double grammar.
 */
object CsvReader:

  /** The parse buffer, 64 KiB. The tests shrink it to force many refills. */
  private[io] val DefaultBufferBytes: Int = 65536

  def read(
      path: Path,
      schema: Vector[ColumnField],
      delimiter: Char = ',',
      hasHeader: Boolean = true,
      projection: Option[Vector[String]] = None,
  ): Dataset[Row] =
    readPartitioned(path, schema, 1, delimiter, hasHeader, projection)

  /**
   * Like the path [[read]] for a stream: one partition, comma separator, a header row, and every
   * column. Closes `in`.
   */
  def read(in: InputStream, schema: Vector[ColumnField]): Dataset[Row] =
    read(in, schema, ',', true, None)

  /** Reads `in` to the end and closes it. The path form above carries the defaults. */
  private[scarlet] def read(
      in: InputStream,
      schema: Vector[ColumnField],
      delimiter: Char,
      hasHeader: Boolean,
      projection: Option[Vector[String]],
  ): Dataset[Row] =
    readWithBuffer(in, schema, 1, delimiter, hasHeader, projection, DefaultBufferBytes)

  /** Internal multi-partition path read; public reads always produce one partition. */
  private[io] def readPartitioned(
      path: Path,
      schema: Vector[ColumnField],
      numPartitions: Int,
      delimiter: Char = ',',
      hasHeader: Boolean = true,
      projection: Option[Vector[String]] = None,
  ): Dataset[Row] =
    readPartitioned(
      Files.newInputStream(path),
      schema,
      numPartitions,
      delimiter,
      hasHeader,
      projection,
    )

  /** Internal multi-partition stream read; public reads always produce one partition. */
  private[io] def readPartitioned(
      in: InputStream,
      schema: Vector[ColumnField],
      numPartitions: Int,
      delimiter: Char,
      hasHeader: Boolean,
      projection: Option[Vector[String]],
  ): Dataset[Row] =
    readWithBuffer(in, schema, numPartitions, delimiter, hasHeader, projection, DefaultBufferBytes)

  private[io] def readWithBuffer(
      in: InputStream,
      schema: Vector[ColumnField],
      numPartitions: Int,
      delimiter: Char,
      hasHeader: Boolean,
      projection: Option[Vector[String]],
      bufferBytes: Int,
  ): Dataset[Row] =
    val prepared =
      try
        if numPartitions < 1 then
          throw ScarletFailure.user(
            s"requirement failed: numPartitions $numPartitions must be positive",
          )
        Prepared.of(schema, projection, delimiter)
      catch case error => Closeables.closeAfterFailure(in, error)
    val scanner =
      try new CsvScanner(in, prepared.converters, delimiter.toInt, bufferBytes)
      catch case error => Closeables.closeAfterFailure(in, error)
    try
      if hasHeader then checkHeader(scanner, schema)
      while scanner.readRecord() do ()
      DatasetPlans.ofColumns(prepared.builders.map(_.input).toVector, numPartitions)
    finally scanner.close()

  def batches(
      path: Path,
      schema: Vector[ColumnField],
      chunkRows: Int = 4096,
      delimiter: Char = ',',
      hasHeader: Boolean = true,
      projection: Option[Vector[String]] = None,
  ): Iterator[Vector[Column]] & AutoCloseable =
    batches(Files.newInputStream(path), schema, chunkRows, delimiter, hasHeader, projection)

  /**
   * Opens `in` for chunked reads; the iterator closes it at the end of the stream or on `close`.
   */
  private[scarlet] def batches(
      in: InputStream,
      schema: Vector[ColumnField],
      chunkRows: Int,
      delimiter: Char,
      hasHeader: Boolean,
      projection: Option[Vector[String]],
  ): Iterator[Vector[Column]] & AutoCloseable =
    ColumnPlans.batches(
      batchesWithBuffer(
        in,
        schema,
        chunkRows,
        delimiter,
        hasHeader,
        projection,
        DefaultBufferBytes,
      ),
    )

  private def batchesWithBuffer(
      in: InputStream,
      schema: Vector[ColumnField],
      chunkRows: Int,
      delimiter: Char,
      hasHeader: Boolean,
      projection: Option[Vector[String]],
      bufferBytes: Int,
  ): CsvBatches =
    val prepared =
      try
        if chunkRows < 1 then
          throw ScarletFailure.user(s"requirement failed: chunkRows $chunkRows must be positive")
        Prepared.of(schema, projection, delimiter)
      catch case error => Closeables.closeAfterFailure(in, error)
    val scanner =
      try new CsvScanner(in, prepared.converters, delimiter.toInt, bufferBytes)
      catch case error => Closeables.closeAfterFailure(in, error)
    val iterator = new CsvBatches(scanner, prepared.builders, chunkRows)
    try
      if hasHeader then checkHeader(scanner, schema)
      iterator
    catch
      case error =>
        scanner.close()
        throw error

  def infer(
      path: Path,
      delimiter: Char = ',',
      sampleRows: Int = 1000,
  ): Vector[ColumnField] =
    infer(Files.newInputStream(path), delimiter, sampleRows)

  /** Infers from `in` and closes it. The first record is the header and supplies the names. */
  private[scarlet] def infer(
      in: InputStream,
      delimiter: Char,
      sampleRows: Int,
  ): Vector[ColumnField] =
    try
      TextCodec.requireCsvDelimiter(delimiter)
      if sampleRows < 1 then
        throw ScarletFailure.user(s"requirement failed: sampleRows $sampleRows must be positive")
    catch case error => Closeables.closeAfterFailure(in, error)
    val scanner = new CsvScanner(in, Array.empty, delimiter.toInt, DefaultBufferBytes)
    inferWith(scanner, sampleRows)

  private def inferWith(scanner: CsvScanner, sampleRows: Int): Vector[ColumnField] =
    try
      val names = scanner.readRecordStrings() match
        case Some(header) if header.nonEmpty => header
        case Some(_) => throw ScarletFailure.user("the header record is empty")
        case None =>
          throw ScarletFailure.user("the file has no header record to infer from")
      if names.distinct.size != names.size then
        throw ScarletFailure.user(
          "requirement failed: the header record has duplicate column names",
        )
      val samples = Iterator
        .continually(scanner.readRecordStrings())
        .takeWhile(_.isDefined)
        .flatMap(identity)
        .take(sampleRows)
        .toVector
      samples.foreach { fields =>
        if fields.size != names.size then
          throw ScarletFailure.user(
            s"a data record has ${fields.size} fields, the header has ${names.size}",
          )
      }
      if samples.isEmpty then names.map(name => ColumnField(name, ColumnKind.Utf8))
      else names.zip(samples.transpose).map { (name, values) => ColumnField(name, kindOf(values)) }
    finally scanner.close()

  private def kindOf(values: Vector[String]): ColumnKind =
    val present = values.filter(text => text.nonEmpty)
    if present.isEmpty then ColumnKind.Utf8
    else if present.forall(text => parses(text, NumberCodecs.int32)) then ColumnKind.Int32
    else if present.forall(text => parses(text, NumberCodecs.int64)) then ColumnKind.Int64
    else if present.forall(isBool) then ColumnKind.Bool
    else if present.forall(isNumber) then ColumnKind.Float64
    else ColumnKind.Utf8

  private def parses[A](text: String, parse: (Array[Byte], Int, Int) => A): Boolean =
    val bytes = text.getBytes(StandardCharsets.UTF_8)
    try
      val _ = parse(bytes, 0, bytes.length)
      true
    catch case _: IllegalArgumentException => false

  private def isBool(text: String): Boolean = text == "true" || text == "false"

  private def isNumber(text: String): Boolean =
    val bytes = text.getBytes(StandardCharsets.UTF_8)
    NumberCodecs.numberShape(bytes, 0, bytes.length)

  private def checkHeader(scanner: CsvScanner, schema: Vector[ColumnField]): Unit =
    scanner.readRecordStrings() match
      case None => ()
      case Some(names) =>
        if names.size != schema.size then
          throw ScarletFailure.user(
            s"line 1: header has ${names.size} fields, the schema has ${schema.size}",
          )
        names.zip(schema).zipWithIndex.foreach { case ((name, field), index) =>
          if name != field.name then
            throw ScarletFailure.user(
              s"line 1: header name ${index + 1} is '$name', the schema expects '${field.name}'",
            )
        }

  /**
   * A lazy [[com.ewoodbury.scarlet.core.TableSource]] over `path`. The file opens on `scan`, one
   * chunk at a time, and the cursor closes it. `projection` and `limit` are honored: `limit` stops
   * the read after that many data rows.
   */
  def source(
      path: Path,
      schema: Vector[ColumnField],
      chunkRows: Int = 4096,
      delimiter: Char = ',',
      hasHeader: Boolean = true,
  ): TableSource =
    source(() => Files.newInputStream(path), schema, chunkRows, delimiter, hasHeader)

  /** Like [[source]] for a path, but each scan calls `open` for a fresh stream. */
  def source(
      open: () => InputStream,
      schema: Vector[ColumnField],
      chunkRows: Int,
      delimiter: Char,
      hasHeader: Boolean,
  ): TableSource =
    new StreamTableSource(
      schema,
      open,
      (in, projection, limit) =>
        BatchCursor.fromInputs(
          batchesWithBuffer(
            in,
            schema,
            chunkRows,
            delimiter,
            hasHeader,
            projection,
            DefaultBufferBytes,
          ),
          limit,
        ),
    )

end CsvReader
