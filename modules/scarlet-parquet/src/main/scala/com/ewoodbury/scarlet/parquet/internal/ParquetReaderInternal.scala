package com.ewoodbury.scarlet.parquet.internal

import java.io.RandomAccessFile
import java.nio.file.Path
import java.util.concurrent.atomic.AtomicReference

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*
import com.ewoodbury.scarlet.core.internal.Check.require
import com.ewoodbury.scarlet.parquet.RowGroupFilter

/**
 * The chunked-read internals behind [[com.ewoodbury.scarlet.parquet.ParquetReader]]: opening a
 * file for one batch per row group and the footer-only [[ParquetTable]] source. These name
 * internal types, so they live in the internal package instead of the exported one.
 */
object ParquetReaderInternal:

  /** Internal multi-partition read; public reads always produce one partition. */
  def readPartitioned(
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
      if meta.numRows > Int.MaxValue.toLong then
        throw new CounterExceeded("parquet read", meta.numRows, Int.MaxValue.toLong)
      val totalRows = meta.numRows.toInt
      val buffers = indices.map(index =>
        ColumnBuffer.of(schemaArray(index), leaves(index), expectedRows = totalRows),
      )
      val reader = new ParquetFileReader(path, file, meta)
      try
        (0 until reader.groupCount).foreach { group =>
          if groupKept(filter, reader, group) then reader.readRowGroup(group, indices, buffers)
          reader.building.close()
        }
      finally reader.close()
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

  def openBatches(
      path: Path,
      schema: Vector[ColumnField],
      projection: Option[Vector[String]],
      predicate: Option[TablePredicate] = None,
      onDecode: (Int, Int) => Unit = (_, _) => (),
      bloom: Option[ScanBloom] = None,
      bloomColumn: Option[String] = None,
      compares: Vector[ScanColumnCompare] = Vector.empty,
      limit: Option[Long] = None,
  ): Iterator[Vector[WideInput]] & AutoCloseable =
    batchesOf(
      ParquetFiles.declared(path, schema),
      projection,
      predicate,
      onDecode,
      bloom,
      bloomColumn,
      compares,
      limit,
    )

  private def batchesOf(
      files: ParquetFiles,
      projection: Option[Vector[String]],
      predicate: Option[TablePredicate],
      onDecode: (Int, Int) => Unit,
      bloom: Option[ScanBloom],
      bloomColumn: Option[String],
      compares: Vector[ScanColumnCompare],
      limit: Option[Long],
  ): Iterator[Vector[WideInput]] & AutoCloseable =
    val scan = files.survey()
    try
      val indices = projected(files.fields, projection)
      val workers = com.ewoodbury.scarlet.core.internal.EngineConfig.get.threadPoolSize
      if scan.groupCount > 1 && workers > 1 then
        scan.close()
        new ParallelParquetBatches(
          files,
          indices,
          predicate,
          workers,
          onDecode,
          bloom,
          bloomColumn,
          compares,
          limit,
        )
      else
        val noted = (group: Int, column: Int) =>
          ParquetPages.note()
          onDecode(group, column)
        new ParquetBatches(
          scan,
          noted,
          files.fields,
          indices,
          predicate,
          bloom,
          bloomColumn,
          compares,
        )
    catch
      case error: RuntimeException =>
        // The parallel path already closed the scan; closing again is a no-op.
        scan.close()
        throw error

  private def openCursor(
      files: ParquetFiles,
      projection: Option[Seq[String]],
      limit: Option[Long],
      predicate: Option[TablePredicate],
      bloom: Option[ScanBloom] = None,
      bloomColumn: Option[String] = None,
      compares: Vector[ScanColumnCompare] = Vector.empty,
  ): ColumnarCursor =
    val names = projection.map { columns =>
      val listed = columns.toVector
      require(listed.nonEmpty, "projection must name a column")
      require(listed.distinct.size == listed.size, "projection names must be unique")
      listed.foreach { name =>
        if !files.fields.exists(_.name == name) then
          throw new IllegalArgumentException(s"column $name is not in the table")
      }
      listed
    }
    limit.foreach { rows =>
      require(rows >= 0L, s"limit $rows must not be negative")
    }
    BatchCursor.fromInputs(
      batchesOf(
        files,
        names,
        predicate,
        (_, _) => (),
        bloom,
        bloomColumn,
        compares,
        limit,
      ),
      limit,
    )

  private def open(path: Path): RandomAccessFile =
    val file = new RandomAccessFile(path.toFile, "r")
    file

  /** The file's leaves must match the declared schema positionally, name and kind alike. */
  def validate(leaves: Vector[LeafSchema], schema: Vector[ColumnField]): Unit =
    // Every scan of a wide table asks this, and nearly every answer is that they match.
    if leaves.length != schema.length || !leaves.corresponds(schema)((leaf, field) =>
        leaf.name == field.name && leaf.kind == field.kind,
      )
    then refuse(leaves, schema)

  private def refuse(leaves: Vector[LeafSchema], schema: Vector[ColumnField]): Unit =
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
      refuseUnsupported(fileKind)
      if fileKind != field.kind then
        throw new IllegalArgumentException(
          s"column '${field.name}' is ${fileKind.label} in the file, the schema expects " +
            s"${field.kind.label}",
        )
    }

  /** The leaf indices to read, in projection order; names must exist and not repeat. */
  def projected(
      schema: Vector[ColumnField],
      projection: Option[Vector[String]],
  ): Vector[Int] =
    val found = projection match
      case None => schema.indices.toVector
      case Some(names) =>
        names.foreach { name =>
          if !schema.exists(_.name == name) then
            throw new IllegalArgumentException(s"projection column '$name' is not in the schema")
        }
        if names.distinct.length != names.length then
          throw new IllegalArgumentException(s"projection names repeat: ${names.mkString(", ")}")
        names.map(name => schema.indexWhere(_.name == name))
    found.foreach(index => schema.lift(index).foreach(field => refuseUnsupported(field.kind)))
    found

  private def refuseUnsupported(kind: ColumnKind): Unit = kind match
    case ColumnKind.Unsupported(reason) => throw ScarletFailure.unsupported(reason)
    case _ => ()

  /**
   * One table over some files: a [[com.ewoodbury.scarlet.core.TableSource]] that can answer an
   * exact footer aggregate without opening a column batch. `footer` reads only the file metadata.
   * Scans still go through [[openBatches]].
   */
  final class ParquetTable private (
      files: ParquetFiles,
      seen: AtomicReference[Option[(Long, ParquetScan)]],
  ) extends BloomTableSource
      with ColumnCompareSource
      with ChunkedTableSource
      with ExactPredicateSource
      with PartialColumnSource:

    private[parquet] def this(files: ParquetFiles) =
      this(files, new AtomicReference(Option.empty[(Long, ParquetScan)]))

    /** One file with the schema that the caller wrote down. */
    def this(path: Path, fields: Vector[ColumnField]) =
      this(ParquetFiles.declared(path, fields))

    /** The first file. */
    def path: Path = files.first

    def schema: Vector[ColumnField] = files.fields

    def reading(parts: Map[String, ColumnPart]): ParquetTable =
      new ParquetTable(files.reading(parts), seen)

    /**
     * Footer metadata, validated against [[schema]]. No data page is decoded. A query reads it
     * once and answers all it asks from that. The next query looks whether the file changed, and
     * reads it again if so. `seen` has the footer that a query read last, with the query's id.
     */
    def footer: ParquetMeta.FileMeta = footers.meta

    /** [[footer]], or `None` when the files do not write column `ordinal` in the same way. */
    private[parquet] def footerOf(ordinal: Int): Option[ParquetMeta.FileMeta] =
      val found = footers
      if found.stored(ordinal) then Some(found.meta) else None

    private def footers: ParquetScan =
      JobScope.current match
        case None => files.footers()
        case Some(job) =>
          seen.get() match
            case Some((reader, found)) if reader == job => found
            case _ =>
              val found = files.footers()
              seen.set(Some((job, found)))
              found

    def scan(projection: Option[Seq[String]], limit: Option[Long]): ColumnarCursor =
      openCursor(files, projection, limit, None)

    override def scan(
        projection: Option[Seq[String]],
        limit: Option[Long],
        predicate: Option[TablePredicate],
    ): ColumnarCursor =
      openCursor(files, projection, limit, predicate)

    def scan(
        projection: Option[Seq[String]],
        limit: Option[Long],
        predicate: Option[TablePredicate],
        bloom: Option[ScanBloom],
        bloomColumn: Option[String],
    ): ColumnarCursor =
      openCursor(files, projection, limit, predicate, bloom, bloomColumn)

    def scanWithCompares(
        projection: Option[Seq[String]],
        limit: Option[Long],
        predicate: Option[TablePredicate],
        compares: Vector[ScanColumnCompare],
    ): ColumnarCursor =
      openCursor(files, projection, limit, predicate, compares = compares)

    override def scanFiltered(
        projection: Option[Seq[String]],
        limit: Option[Long],
        predicate: Option[TablePredicate],
        bloom: Option[ScanBloom],
        bloomColumn: Option[String],
        compares: Vector[ScanColumnCompare],
    ): ColumnarCursor =
      openCursor(files, projection, limit, predicate, bloom, bloomColumn, compares)

    override def foldChunks[S](
        projection: Option[Seq[String]],
        predicate: Option[TablePredicate],
        bloom: Option[ScanBloom],
        bloomColumn: Option[String],
        compares: Vector[ScanColumnCompare],
        workers: Int,
        newState: () => S,
        onChunk: (S, Vector[WideInput], ChunkSpan) => Boolean,
    ): Vector[S] =
      ParquetChunkFold.foldChunks(
        files,
        projection.map(_.toVector),
        predicate,
        bloom,
        bloomColumn,
        compares,
        workers,
        newState,
        onChunk,
      )

end ParquetReaderInternal
