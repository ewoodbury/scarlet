package com.ewoodbury.scarlet.parquet

import java.io.RandomAccessFile
import java.nio.file.Path

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.*

/**
 * The Parquet file reader. `read` materializes the whole file into a `Dataset[Row]`; `batches`
 * yields one column batch per row group, so memory stays bounded by the largest row group.
 *
 * The reader maps a file's flat schema onto the declared
 * [[com.ewoodbury.scarlet.core.ColumnField]] schema positionally: column count, names, and kinds
 * must agree, decimals down to precision and scale. It reads files compressed with UNCOMPRESSED,
 * SNAPPY, or ZSTD, with PLAIN or RLE_DICTIONARY values and v1 data pages; other codecs, v2 pages,
 * dictionary-encoded files with other encodings, nested schemas, TIMESTAMP(NANOS), TIME, and INT96
 * columns are refused by name. A bare BYTE_ARRAY leaf reads as Binary and a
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
    readPartitioned(path, schema, 1, projection, filter)

  /** Internal multi-partition read; public reads always produce one partition. */
  private[parquet] def readPartitioned(
      path: Path,
      schema: Vector[ColumnField],
      numPartitions: Int,
      projection: Option[Vector[String]] = None,
      filter: Option[RowGroupFilter] = None,
  ): Dataset[Row] =
    require(numPartitions >= 1, s"numPartitions $numPartitions must be positive")
    val file = open(path)
    try
      val meta = ParquetMeta.readFooter(file)
      validate(meta.leaves, schema)
      filter.foreach(RowGroupFilter.requireKnown(_, schema))
      val indices = projected(schema, projection)
      val schemaArray = schema.toArray
      val leaves = meta.leaves.toArray
      val buffers = indices.map(index => ColumnBuffer.of(schemaArray(index), leaves(index)))
      val reader = new ParquetFileReader(path, file, meta)
      (0 until reader.groupCount).foreach { group =>
        if groupKept(filter, reader, group) then reader.readRowGroup(group, indices, buffers)
      }
      Dataset.ofColumns(buffers.map(_.input), numPartitions)
    finally file.close()

  /** A row group is read unless the filter's statistics prove it holds no matching rows. */
  private def groupKept(
      filter: Option[RowGroupFilter],
      reader: ParquetFileReader,
      group: Int,
  ): Boolean = filter match
    case None => true
    case Some(predicate) =>
      reader.statisticsOf(group).find(_.name == predicate.columnName) match
        case Some(stats) => predicate.mayMatch(stats)
        case None => true

  /**
   * A lazy [[com.ewoodbury.scarlet.core.TableSource]] over `path`. Each scan opens the file, reads
   * one row group at a time, and the cursor closes it. `projection` and `limit` are honored. The
   * file needs no dependency beyond the ones `batches` already uses.
   */
  def source(path: Path, fields: Vector[ColumnField]): TableSource =
    new TableSource:
      def schema: Vector[ColumnField] = fields

      def scan(projection: Option[Seq[String]], limit: Option[Long]): ColumnarCursor =
        openCursor(path, fields, projection, limit, None)

      override def scan(
          projection: Option[Seq[String]],
          limit: Option[Long],
          predicate: Option[TablePredicate],
      ): ColumnarCursor =
        openCursor(path, fields, projection, limit, predicate)

  private def openCursor(
      path: Path,
      fields: Vector[ColumnField],
      projection: Option[Seq[String]],
      limit: Option[Long],
      predicate: Option[TablePredicate],
  ): ColumnarCursor =
    val names = projection.map { columns =>
      val listed = columns.toVector
      require(listed.nonEmpty, "projection must name a column")
      require(listed.distinct.size == listed.size, "projection names must be unique")
      listed.foreach { name =>
        if !fields.exists(_.name == name) then
          throw new IllegalArgumentException(s"column $name is not in the table")
      }
      listed
    }
    limit.foreach { rows =>
      require(rows >= 0L, s"limit $rows must not be negative")
    }
    BatchCursor.fromInputs(openBatches(path, fields, names, predicate), limit)

  /** Opens `path` for chunked reads; one column batch per row group, in file order. */
  def batches(
      path: Path,
      schema: Vector[ColumnField],
      projection: Option[Vector[String]] = None,
  ): Iterator[Vector[Column]] & AutoCloseable =
    Column.batches(openBatches(path, schema, projection))

  private[parquet] def openBatches(
      path: Path,
      schema: Vector[ColumnField],
      projection: Option[Vector[String]],
      predicate: Option[TablePredicate] = None,
      onDecode: (Int, Int) => Unit = (_, _) => (),
  ): ParquetBatches =
    val file = open(path)
    try
      val meta = ParquetMeta.readFooter(file)
      validate(meta.leaves, schema)
      val indices = projected(schema, projection)
      new ParquetBatches(
        new ParquetFileReader(path, file, meta, onDecode),
        schema,
        indices,
        predicate,
      )
    catch
      case error: RuntimeException =>
        file.close()
        throw error

  private def open(path: Path): RandomAccessFile =
    val file = new RandomAccessFile(path.toFile, "r")
    file

  /** The file's leaves must match the declared schema positionally, name and kind alike. */
  private def validate(leaves: Vector[LeafSchema], schema: Vector[ColumnField]): Unit =
    if leaves.length != schema.length then
      throw new IllegalArgumentException(
        s"the file has ${leaves.length} columns, the schema declares ${schema.length}",
      )
    leaves.zip(schema).zipWithIndex.foreach { case ((leaf, field), index) =>
      if leaf.name != field.name then
        throw new IllegalArgumentException(
          s"column $index is '${leaf.name}' in the file, the schema expects '${field.name}'",
        )
      val fileKind = leaf.kind
      if fileKind != field.kind then
        throw new IllegalArgumentException(
          s"column '${field.name}' is ${describe(fileKind)} in the file, the schema expects " +
            s"${describe(field.kind)}",
        )
    }

  /**
   * Kinds name themselves the way the writer's refusals do, so a mismatch reads the same either
   * way around: a decimal's precision and scale sit behind a comma and a space.
   */
  private def describe(kind: ColumnKind): String = kind match
    case ColumnKind.Decimal(precision, scale) => s"Decimal($precision, $scale)"
    case ColumnKind.Int32 => "Int32"
    case ColumnKind.Int64 => "Int64"
    case ColumnKind.Float64 => "Float64"
    case ColumnKind.Bool => "Bool"
    case ColumnKind.Utf8 => "Utf8"
    case ColumnKind.Float32 => "Float32"
    case ColumnKind.Date => "Date"
    case ColumnKind.Timestamp => "Timestamp"
    case ColumnKind.Time => "Time"
    case ColumnKind.Binary => "Binary"
    case ColumnKind.Uuid => "Uuid"

  /** The leaf indices to read, in projection order; names must exist and not repeat. */
  private def projected(
      schema: Vector[ColumnField],
      projection: Option[Vector[String]],
  ): Vector[Int] =
    projection match
      case None => schema.indices.toVector
      case Some(names) =>
        names.foreach { name =>
          if !schema.exists(_.name == name) then
            throw new IllegalArgumentException(s"projection column '$name' is not in the schema")
        }
        if names.distinct.length != names.length then
          throw new IllegalArgumentException(s"projection names repeat: ${names.mkString(", ")}")
        names.map(name => schema.indexWhere(_.name == name))

  /**
   * Sound row-group pruning for a pushed [[TablePredicate]]. A predicate returns `true` whenever
   * the file's statistics cannot prove the group empty, so a matching row is never dropped. Only
   * integer-like columns with min/max bounds and null counts are used; nulls never pass a numeric
   * compare, and `NOT` is never pruned.
   */
  private[parquet] object PredicatePrune:

    def mayMatch(
        predicate: TablePredicate,
        schema: Vector[ColumnField],
        stats: Vector[ColumnStatistics],
    ): Boolean = predicate match
      case TablePredicate.Compare(column, op, value) =>
        compareMayMatch(column, op, value, schema, stats)
      case TablePredicate.IsNull(column) =>
        stats.find(_.name == column) match
          case Some(found) => !found.nullCount.contains(0L)
          case None => true
      case TablePredicate.IsNotNull(column) =>
        stats.find(_.name == column) match
          case Some(found) => !found.allNull
          case None => true
      case TablePredicate.And(left, right) =>
        mayMatch(left, schema, stats) && mayMatch(right, schema, stats)
      case TablePredicate.Or(left, right) =>
        mayMatch(left, schema, stats) || mayMatch(right, schema, stats)
      case TablePredicate.Not(_) => true

    private def compareMayMatch(
        column: String,
        op: TableCompareOp,
        value: Cell,
        schema: Vector[ColumnField],
        stats: Vector[ColumnStatistics],
    ): Boolean =
      val decided =
        for
          field <- schema.find(_.name == column)
          bound <- numericBound(field.kind, value)
          found <- stats.find(_.name == column)
        yield compareStats(op, bound, found)
      decided.getOrElse(true)

    private def compareStats(
        op: TableCompareOp,
        bound: Long,
        stats: ColumnStatistics,
    ): Boolean =
      if stats.allNull then false
      else
        op match
          case TableCompareOp.Gt => stats.max.forall(_ > bound)
          case TableCompareOp.Ge => stats.max.forall(_ >= bound)
          case TableCompareOp.Lt => stats.min.forall(_ < bound)
          case TableCompareOp.Le => stats.min.forall(_ <= bound)
          case TableCompareOp.Eq =>
            stats.min.forall(_ <= bound) && stats.max.forall(_ >= bound)
          case TableCompareOp.Ne =>
            !(stats.min.contains(bound) && stats.max.contains(bound))
          case TableCompareOp.Like | TableCompareOp.Unlike => true

    private def numericBound(kind: ColumnKind, value: Cell): Option[Long] =
      (kind, value) match
        case (ColumnKind.Int32, Cell.Int32(v)) => Some(v.toLong)
        case (ColumnKind.Int64, Cell.Int64(v)) => Some(v)
        case (ColumnKind.Date, Cell.Date(days)) => Some(days.toLong)
        case (ColumnKind.Timestamp, Cell.Timestamp(micros)) => Some(micros)
        case (ColumnKind.Decimal(_, scale), Cell.Decimal(_, cellScale, v)) if scale == cellScale =>
          Some(v)
        case _ => None

end ParquetReader
