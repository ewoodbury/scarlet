package com.ewoodbury.scarlet.parquet

import java.io.RandomAccessFile
import java.nio.charset.StandardCharsets
import java.nio.file.Path

import com.ewoodbury.scarlet.api.internal.{ColumnPlans, DatasetPlans}
import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{BatchCursor, TextRule}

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
      val totalRows = math.min(meta.numRows, Int.MaxValue.toLong).toInt
      val buffers = indices.map(index =>
        ColumnBuffer.of(schemaArray(index), leaves(index), expectedRows = totalRows),
      )
      val reader = new ParquetFileReader(path, file, meta)
      (0 until reader.groupCount).foreach { group =>
        if groupKept(filter, reader, group) then reader.readRowGroup(group, indices, buffers)
      }
      DatasetPlans.ofColumns(buffers.map(_.input), numPartitions)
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
    new ParquetTable(path, fields)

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
    ColumnPlans.batches(openBatches(path, schema, projection))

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
      val noted = (group: Int, column: Int) =>
        ParquetPages.note()
        onDecode(group, column)
      new ParquetBatches(
        new ParquetFileReader(path, file, meta, noted),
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
          s"column '${field.name}' is ${fileKind.label} in the file, the schema expects " +
            s"${field.kind.label}",
        )
    }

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

  /**
   * A parquet [[TableSource]] that can answer an exact footer aggregate without opening a column
   * batch. `footer` reads only the file metadata. Scans still go through [[openBatches]].
   */
  private[parquet] final class ParquetTable(val path: Path, fields: Vector[ColumnField])
      extends TableSource:

    def schema: Vector[ColumnField] = fields

    /** Footer metadata, validated against [[schema]]. No data page is decoded. */
    lazy val footer: ParquetMeta.FileMeta =
      val file = open(path)
      try
        val meta = ParquetMeta.readFooter(file)
        validate(meta.leaves, fields)
        meta
      finally file.close()

    def scan(projection: Option[Seq[String]], limit: Option[Long]): ColumnarCursor =
      openCursor(path, fields, projection, limit, None)

    override def scan(
        projection: Option[Seq[String]],
        limit: Option[Long],
        predicate: Option[TablePredicate],
    ): ColumnarCursor =
      openCursor(path, fields, projection, limit, predicate)

end ParquetReader

/**
 * Exact footer aggregates for a [[ParquetReader.ParquetTable]]. `None` means the scan must run. A
 * decided SQL null is [[Cell.Null]], not `None`.
 */
private[scarlet] object ParquetAggregates:

  def countRows(source: TableSource): Option[Long] =
    meta(source).flatMap(countOf)

  def countPresent(source: TableSource, ordinal: Int): Option[Long] =
    meta(source).flatMap(presentOf(_, ordinal))

  def minimum(source: TableSource, ordinal: Int): Option[Cell] =
    meta(source).flatMap(extremum(_, source.schema, ordinal, least = true))

  def maximum(source: TableSource, ordinal: Int): Option[Cell] =
    meta(source).flatMap(extremum(_, source.schema, ordinal, least = false))

  /**
   * Min or max of one leaf from row-group statistics. `None` when a non-empty group lacks an exact
   * bound the engine can order. Every group empty or all-null is [[Cell.Null]].
   */
  private[parquet] def extremum(
      meta: ParquetMeta.FileMeta,
      schema: Vector[ColumnField],
      ordinal: Int,
      least: Boolean,
  ): Option[Cell] =
    (schema.lift(ordinal), meta.leaves.lift(ordinal)) match
      case (Some(field), Some(leaf)) if leaf.kind == field.kind =>
        foldExtremum(meta, leaf, field, ordinal, least)
      case _ => None

  private def meta(source: TableSource): Option[ParquetMeta.FileMeta] = source match
    case table: ParquetReader.ParquetTable => Some(table.footer)
    case _ => None

  private def countOf(meta: ParquetMeta.FileMeta): Option[Long] =
    meta.rowGroups.foldLeft(Option(0L)) { (total, group) =>
      total.flatMap { found =>
        if group.numRows < 0L then None else Some(found + group.numRows)
      }
    }

  private def presentOf(meta: ParquetMeta.FileMeta, ordinal: Int): Option[Long] =
    if ordinal < 0 || ordinal >= meta.leaves.length then None
    else
      meta.rowGroups.foldLeft(Option(0L)) { (acc, group) =>
        acc.flatMap { total =>
          if group.numRows == 0L then Some(total)
          else
            group.chunks.lift(ordinal).flatMap(_.statistics).flatMap(_.nullCount) match
              case Some(nulls) if nulls >= 0L && nulls <= group.numRows =>
                Some(total + (group.numRows - nulls))
              case _ => None
        }
      }

  private def foldExtremum(
      meta: ParquetMeta.FileMeta,
      leaf: LeafSchema,
      field: ColumnField,
      ordinal: Int,
      least: Boolean,
  ): Option[Cell] =
    field.kind match
      case ColumnKind.Float32 | ColumnKind.Float64 | ColumnKind.Bool => None
      case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Date | ColumnKind.Timestamp |
          ColumnKind.Decimal(_, _) | ColumnKind.Utf8 =>
        val orderKnown = meta.columnOrders.lift(ordinal).contains(true)
        val folded = meta.rowGroups.foldLeft(Option(Option.empty[Cell])) { (acc, group) =>
          acc.flatMap(best => absorb(group, leaf, field, ordinal, orderKnown, least, best))
        }
        folded.map(_.getOrElse(Cell.Null))
      case _ => None

  private def absorb(
      group: ParquetMeta.RowGroupMeta,
      leaf: LeafSchema,
      field: ColumnField,
      ordinal: Int,
      orderKnown: Boolean,
      least: Boolean,
      best: Option[Cell],
  ): Option[Option[Cell]] =
    if group.numRows == 0L then Some(best)
    else
      group.chunks.lift(ordinal) match
        case None => None
        case Some(chunk) =>
          val nulls = chunk.statistics.flatMap(_.nullCount)
          if nulls.exists(count => count < 0L || count > group.numRows) then None
          else if nulls.contains(group.numRows) then Some(best)
          else
            chunk.statistics.flatMap(sideCell(_, leaf, field, orderKnown, least)) match
              case None => None
              case Some(cell) => Some(Some(best.fold(cell)(tighter(_, cell, least))))

  private def sideCell(
      stats: ParquetMeta.ChunkStatistics,
      leaf: LeafSchema,
      field: ColumnField,
      orderKnown: Boolean,
      least: Boolean,
  ): Option[Cell] =
    field.kind match
      case ColumnKind.Utf8 =>
        val (minBytes, maxBytes) = ParquetPredicateEval.usableText(stats, orderKnown)
        val chosen = if least then minBytes else maxBytes
        chosen.flatMap(utf8).map(Cell.Utf8(_))
      case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Date | ColumnKind.Timestamp |
          ColumnKind.Decimal(_, _) =>
        val exact = if least then stats.minExact else stats.maxExact
        val bytes = if least then stats.minBytes else stats.maxBytes
        if exact then bytes.flatMap(integerCell(field.kind, _, leaf.physical)) else None
      case _ => None

  private def integerCell(kind: ColumnKind, bytes: Array[Byte], physical: Int): Option[Cell] =
    ParquetMeta.statLong(physical, bytes).flatMap { value =>
      kind match
        case ColumnKind.Int32 => Some(Cell.Int32(value.toInt))
        case ColumnKind.Int64 => Some(Cell.Int64(value))
        case ColumnKind.Date => Some(Cell.Date(value.toInt))
        case ColumnKind.Timestamp => Some(Cell.Timestamp(value))
        case ColumnKind.Decimal(precision, scale) => Some(Cell.Decimal(precision, scale, value))
        case _ => None
    }

  private def utf8(bytes: Array[Byte]): Option[String] =
    val text = new String(bytes, StandardCharsets.UTF_8)
    val encoded = text.getBytes(StandardCharsets.UTF_8)
    if java.util.Arrays.equals(encoded, bytes) then Some(text) else None

  private def tighter(left: Cell, right: Cell, least: Boolean): Cell = (left, right) match
    case (Cell.Int32(a), Cell.Int32(b)) => Cell.Int32(pick(a.toLong, b.toLong, least).toInt)
    case (Cell.Int64(a), Cell.Int64(b)) => Cell.Int64(pick(a, b, least))
    case (Cell.Date(a), Cell.Date(b)) => Cell.Date(pick(a.toLong, b.toLong, least).toInt)
    case (Cell.Timestamp(a), Cell.Timestamp(b)) => Cell.Timestamp(pick(a, b, least))
    case (Cell.Decimal(precision, scale, a), Cell.Decimal(_, _, b)) =>
      Cell.Decimal(precision, scale, pick(a, b, least))
    case (Cell.Utf8(a), Cell.Utf8(b)) => Cell.Utf8(pickText(a, b, least))
    case _ => left

  private def pick(left: Long, right: Long, least: Boolean): Long =
    if least == (left <= right) then left else right

  private def pickText(left: String, right: String, least: Boolean): String =
    if least == (TextRule.compare(left, right) <= 0) then left else right

/** How many data pages a scan decoded. Footer reads and dictionary inspection do not count. */
private[parquet] object ParquetPages:
  private val decoded = new java.util.concurrent.atomic.AtomicInteger

  def reset(): Unit =
    val _ = decoded.set(0)

  def note(): Unit =
    val _ = decoded.incrementAndGet()

  def count: Int = decoded.get()
