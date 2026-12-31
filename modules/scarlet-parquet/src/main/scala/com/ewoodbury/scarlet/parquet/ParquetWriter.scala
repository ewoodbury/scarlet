package com.ewoodbury.scarlet.parquet

import java.io.{ByteArrayOutputStream, OutputStream}
import java.nio.charset.StandardCharsets
import java.nio.file.{AtomicMoveNotSupportedException, Files, Path, StandardCopyOption}

import scala.annotation.nowarn
import scala.collection.mutable.ArrayBuffer
import scala.reflect.ClassTag

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.{DatasetPlans, EachRow}
import com.ewoodbury.scarlet.core.internal.{
  Decimal38,
  DecimalRules,
  Plan,
  UnsupportedColumn,
  WideFields,
}
import com.ewoodbury.scarlet.core.{BinaryBytes, Cell, ColumnField, ColumnKind, Row}
import com.ewoodbury.scarlet.parquet.internal.*

/**
 * The Parquet writer: it collects the rows in partition order and writes a file with every column
 * OPTIONAL, definition levels RLE-encoded, optional page compression ([[ParquetCompression]]; the
 * default is uncompressed), and per-column statistics (null count everywhere, min/max for the
 * ordered integer-like and text kinds; float and boolean columns carry no bound, since PLAIN
 * statistics for them have no agreed NaN and bit semantics). A row group of at most
 * [[PlainPageRows]] rows is one data page, and a low-cardinality integer, decimal, text, or binary
 * chunk also gets one PLAIN dictionary page and an `RLE_DICTIONARY` data page when that encoding
 * is smaller than PLAIN. A longer group is PLAIN pages of [[PlainPageRows]] rows, with no
 * dictionary. Every chunk then records a ColumnIndex and an OffsetIndex after its data bytes.
 * Floats stay PLAIN because NaN has no dictionary key, and booleans stay PLAIN because their bit
 * packing is already denser. The file footer names the type-defined column order. Rows are written
 * one row group at a time, so memory holds one group plus its page buffers; the path form writes
 * to a temporary sibling file and renames it into place only on success.
 *
 * Rows are written as the query makes them, and at most one row group of them is in memory. A
 * query that sorts, groups or joins has its result in memory, as columns, before the first row is
 * written.
 *
 * The schema comes from the collection's first row. An empty collection takes its schema from the
 * plan when the plan carries one with at least one column, and writes a file with zero row groups;
 * an empty collection whose schema is not on its plan is refused: there is nothing to derive
 * column names and kinds from. Decimals ride INT32 up to precision 9 and INT64 above it, the
 * unscaled long the wide representation stores; precision above 18 is refused for the same reason.
 * Dates ride INT32 day counts annotated DATE and timestamps INT64 micros annotated
 * TIMESTAMP_MICROS. TIME columns ride INT64 micros annotated TIME_MICROS. Binary columns write
 * bare BYTE_ARRAY values and UUID columns write FIXED_LEN_BYTE_ARRAY(16) values annotated with the
 * logical UUID type (the first eight big-endian bytes are the msb and the last eight the lsb). A
 * struct, list or map is written as the specification describes.
 */
object ParquetWriter:

  // The temp sibling must be deleted even on an Error (e.g. OOM) before rethrowing.
  @nowarn("id=E235")
  def write(
      collection: Dataset[Row],
      path: Path,
      rowGroupRows: Int = 65536,
      compression: ParquetCompression = ParquetCompression.Uncompressed,
  ): Unit =
    require(rowGroupRows >= 1, s"rowGroupRows $rowGroupRows must be positive")
    val temp = Files.createTempFile(
      path.toAbsolutePath.getParent,
      path.getFileName.toString + ".",
      ".tmp",
    )
    try
      val out = Files.newOutputStream(temp)
      try write(collection, out, rowGroupRows, compression)
      finally out.close()
      moveIntoPlace(temp, path)
    catch
      case error: Throwable =>
        try Files.deleteIfExists(temp)
        catch case _: Exception => ()
        throw error

  /**
   * Writes and flushes uncompressed; `out` stays open — the caller owns it. The path form carries
   * the defaults.
   */
  def write(
      collection: Dataset[Row],
      out: OutputStream,
      rowGroupRows: Int,
  ): Unit =
    write(collection, out, rowGroupRows, ParquetCompression.Uncompressed)

  /**
   * Writes and flushes with `compression`; `out` stays open — the caller owns it. When the query
   * fails, `out` can have part of a file.
   */
  @SuppressWarnings(
    Array("org.wartremover.warts.Var", "org.wartremover.warts.MutableDataStructures"),
  )
  def write(
      collection: Dataset[Row],
      out: OutputStream,
      rowGroupRows: Int,
      compression: ParquetCompression,
  ): Unit =
    require(rowGroupRows >= 1, s"rowGroupRows $rowGroupRows must be positive")
    val counting = new CountingOutputStream(out)
    counting.write(Array[Byte]('P', 'A', 'R', '1'))
    @SuppressWarnings(
      Array("org.wartremover.warts.Var", "org.wartremover.warts.MutableDataStructures"),
    )
    def flushGroup(
        groupRows: ArrayBuffer[Row],
        schema: Vector[ColumnField],
        rowGroups: ArrayBuffer[ParquetMeta.RowGroupMeta],
    ): Unit =
      if groupRows.nonEmpty then
        val chunks = LeafWrite.leavesOf(schema).map { leaf =>
          writeColumnChunk(
            counting,
            () => counting.position,
            groupRows.toVector,
            leaf,
            compression,
          )
        }
        val _ = rowGroups.addOne(ParquetMeta.RowGroupMeta(groupRows.length.toLong, chunks))
        groupRows.clear()
    var schema: Vector[ColumnField] = Vector.empty
    val rowGroups = ArrayBuffer.empty[ParquetMeta.RowGroupMeta]
    val groupRows = ArrayBuffer.empty[Row]
    var total = 0L
    EachRow.of(collection) { row =>
      if total == 0 then schema = row.fields
      require(
        row.fields == schema,
        "the collection's rows disagree on their schema",
      )
      require(
        row.cells.length == schema.length,
        s"a row has ${row.cells.length} cells, the schema has ${schema.length}",
      )
      row.cells.zip(schema).foreach { (cell, field) =>
        LeafWrite.check(field.name, field.kind, cell)(checkCell)
      }
      val _ = groupRows.addOne(row)
      total += 1
      if groupRows.length == rowGroupRows then flushGroup(groupRows, schema, rowGroups)
    }
    val effectiveSchema =
      if total > 0 then schema
      else
        WideFields.known(unwrapSchemaPreserving(DatasetPlans.plan(collection))) match
          case Some(fields) if fields.nonEmpty => fields
          case _ =>
            throw new IllegalArgumentException(
              "cannot write an empty collection: the Parquet schema comes from its first row",
            )
    flushGroup(groupRows, effectiveSchema, rowGroups)
    val footer = footerOf(effectiveSchema, total, rowGroups.toVector)
    counting.write(footer)
    counting.write(footer.length & 0xff)
    counting.write((footer.length >>> 8) & 0xff)
    counting.write((footer.length >>> 16) & 0xff)
    counting.write((footer.length >>> 24) & 0xff)
    counting.write(Array[Byte]('P', 'A', 'R', '1'))
    out.flush()

  /**
   * The schema on an empty collection's plan. `WideFields.known` does not walk the row-path
   * wrappers that keep the same rows, so unwrap those first.
   */
  private def unwrapSchemaPreserving(plan: Plan[?]): Plan[?] =
    plan match
      case Plan.FilterOp(source, _) => unwrapSchemaPreserving(source)
      case Plan.RepartitionOp(source, _) => unwrapSchemaPreserving(source)
      case Plan.CoalesceOp(source, _) => unwrapSchemaPreserving(source)
      case other => other

  /** Counts bytes written so column chunk offsets can be recorded against the live stream. */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private final class CountingOutputStream(delegate: OutputStream) extends OutputStream:
    private var total: Long = 0L
    def position: Long = total
    override def write(byte: Int): Unit =
      delegate.write(byte)
      total += 1
    override def write(bytes: Array[Byte], offset: Int, length: Int): Unit =
      delegate.write(bytes, offset, length)
      total += length

  private def moveIntoPlace(temp: Path, path: Path): Unit =
    try
      val _ = Files.move(temp, path, StandardCopyOption.ATOMIC_MOVE)
    catch
      case _: AtomicMoveNotSupportedException =>
        val _ = Files.move(temp, path, StandardCopyOption.REPLACE_EXISTING)

  /** Past this many rows a chunk is PLAIN pages, so a reader can skip a page. */
  private val PlainPageRows: Int = 20000

  /**
   * One row group's column chunk. A short group stays one page and may use a dictionary. A longer
   * group is PLAIN pages of [[PlainPageRows]] rows. The column and offset indexes follow the data
   * and are not part of the chunk's compressed size.
   */
  @SuppressWarnings(
    Array("org.wartremover.warts.Var", "org.wartremover.warts.MutableDataStructures"),
  )
  private def writeColumnChunk(
      out: OutputStream,
      position: () => Long,
      groupRows: Vector[Row],
      leaf: LeafWrite,
      compression: ParquetCompression,
  ): ParquetMeta.ColumnChunkMeta =
    val field = leaf.field
    val where = s"column '${field.name}'"
    val split = groupRows.length > PlainPageRows
    val slices = if split then groupRows.grouped(PlainPageRows).toVector else Vector(groupRows)
    var compressedTotal = 0L
    var uncompressedTotal = 0L
    var dictionaryOffset = Option.empty[Long]
    var dataPageOffset = 0L
    var nullCount = 0
    var valueCount = 0L
    var chunkMin = Option.empty[Array[Byte]]
    var chunkMax = Option.empty[Array[Byte]]
    val locations = ArrayBuffer.empty[ParquetMeta.PageLocation]
    val pageStats = ArrayBuffer.empty[ParquetMeta.PageStats]
    var firstRow = 0L
    slices.zipWithIndex.foreach { (slice, sliceIndex) =>
      val encoded = encodeSlice(where, slice, leaf, allowDictionary = !split)
      valueCount += encoded.count
      nullCount += encoded.nullCount
      chunkMin = combineBound(field.kind, chunkMin, encoded.minBytes, wantMin = true)
      chunkMax = combineBound(field.kind, chunkMax, encoded.maxBytes, wantMin = false)
      val (valueBytes, dictionary) =
        if split then (encoded.plain, None) else selectEncoding(encoded.plain, encoded.offered)
      if sliceIndex == 0 then
        dictionaryOffset = dictionary.map { (dictPlain, entries) =>
          val compressedDict =
            ParquetCompressionCodecs.compress(compression.codecId, dictPlain, where)
          val dictHeader = dictionaryPageHeader(entries, dictPlain.length, compressedDict.length)
          val offset = position()
          out.write(dictHeader)
          out.write(compressedDict)
          compressedTotal += dictHeader.length + compressedDict.length
          uncompressedTotal += dictHeader.length + dictPlain.length
          offset
        }
      val encoding =
        if dictionary.isDefined then ParquetFormat.RleDictionary else ParquetFormat.Plain
      val uncompressedBody = pageBody(leaf, encoded, valueBytes)
      val compressedBody =
        ParquetCompressionCodecs.compress(compression.codecId, uncompressedBody, where)
      val header =
        dataPageHeader(encoded.count, uncompressedBody.length, compressedBody.length, encoding)
      val offset = position()
      if sliceIndex == 0 then dataPageOffset = offset
      out.write(header)
      out.write(compressedBody)
      val pageBytes = header.length + compressedBody.length
      compressedTotal += pageBytes
      uncompressedTotal += header.length + uncompressedBody.length
      val _ = locations.addOne(
        ParquetMeta.PageLocation(offset, pageBytes, firstRow),
      )
      val nullPage = encoded.nullCount == encoded.count
      val minRaw =
        if nullPage then Array.empty[Byte] else encoded.minBytes.getOrElse(Array.empty[Byte])
      val maxRaw =
        if nullPage then Array.empty[Byte] else encoded.maxBytes.getOrElse(Array.empty[Byte])
      val _ = pageStats.addOne(
        ParquetMeta.PageStats(nullPage, minRaw, maxRaw, Some(encoded.nullCount.toLong)),
      )
      firstRow += slice.length
    }
    val columnBytes = ParquetMeta.columnIndexBytes(pageStats.toVector)
    val offsetBytes = ParquetMeta.offsetIndexBytes(locations.toVector)
    val columnAt = position()
    out.write(columnBytes)
    val offsetAt = position()
    out.write(offsetBytes)
    ParquetMeta.ColumnChunkMeta(
      physicalOf(field.kind),
      compression.codecId,
      valueCount,
      uncompressedTotal,
      compressedTotal,
      dataPageOffset,
      dictionaryOffset,
      Some(ParquetMeta.ChunkStatistics(Some(nullCount.toLong), chunkMin, chunkMax)),
      Some(
        ParquetMeta.PageIndexLocation(
          columnAt,
          columnBytes.length,
          offsetAt,
          offsetBytes.length,
        ),
      ),
    )

  private final case class EncodedSlice(
      definitions: Array[Int],
      repetitions: Array[Int],
      plain: Array[Byte],
      minBytes: Option[Array[Byte]],
      maxBytes: Option[Array[Byte]],
      nullCount: Int,
      offered: Option[(Array[Byte], Array[Int])],
  ):
    def count: Int = definitions.length

  /** The PLAIN values, bounds, and optional dictionary offer for one page of rows. */
  @SuppressWarnings(
    Array("org.wartremover.warts.Var", "org.wartremover.warts.MutableDataStructures"),
  )
  private def encodeSlice(
      where: String,
      rows: Vector[Row],
      leaf: LeafWrite,
      allowDictionary: Boolean,
  ): EncodedSlice =
    val field = leaf.field
    val shredded = if leaf.flat then None else Some(leaf.shred(rows))
    val cells = shredded.fold(rows.map(row => row.cells.lift(leaf.column).getOrElse(Cell.Null)))(
      _.cells,
    )
    // 1 for a value and 0 for a null, which are the levels of a leaf outside of any group.
    val levels = new Array[Int](cells.length)
    val valueOut = ByteArrayOutputStream()
    var minBytes = Option.empty[Array[Byte]]
    var maxBytes = Option.empty[Array[Byte]]
    var offered = Option.empty[(Array[Byte], Array[Int])]
    field.kind match
      case ColumnKind.Unsupported(reason) => UnsupportedColumn.refuse(reason)
      case kind: ColumnKind.Nested => UnsupportedColumn.nested(kind)
      case ColumnKind.Int32 | ColumnKind.Date =>
        val expected = if field.kind == ColumnKind.Date then "Date" else "Int32"
        val values = gather(where, expected, cells, levels) {
          case Cell.Int32(value) => value
          case Cell.Date(value) => value
        }
        PlainCodecs.int32(valueOut, values)
        val bounds = intBounds(values)(PlainCodecs.statInt32)
        minBytes = bounds._1
        maxBytes = bounds._2
        offered = intOffer(values)
      case ColumnKind.Int64 | ColumnKind.Timestamp | ColumnKind.Time =>
        val expected = field.kind match
          case ColumnKind.Timestamp => "Timestamp"
          case ColumnKind.Time => "Time"
          case _ => "Int64"
        val values = gather(where, expected, cells, levels) {
          case Cell.Int64(value) => value
          case Cell.Timestamp(value) => value
          case Cell.Time(value) => value
        }
        PlainCodecs.int64(valueOut, values)
        val bounds = intBounds(values)(PlainCodecs.statInt64)
        minBytes = bounds._1
        maxBytes = bounds._2
        offered = longOffer(values)
      case ColumnKind.Float64 =>
        val values = gather(where, "Float64", cells, levels) { case Cell.Float64(value) =>
          value
        }
        PlainCodecs.double(valueOut, values)
      case ColumnKind.Float32 =>
        val values = gather(where, "Float32", cells, levels) { case Cell.Float32(value) =>
          value
        }
        PlainCodecs.float(valueOut, values)
      case ColumnKind.Bool =>
        val values = gather(where, "Bool", cells, levels) { case Cell.Bool(value) =>
          value
        }
        PlainCodecs.bool(valueOut, values)
      case ColumnKind.Utf8 =>
        val values = gather(where, "Utf8", cells, levels) { case Cell.Utf8(value) =>
          value
        }
        val encoded = values.map(_.getBytes(StandardCharsets.UTF_8))
        PlainCodecs.byteArray(valueOut, encoded)
        val bounds = textBounds(values)
        minBytes = bounds._1
        maxBytes = bounds._2
        offered = byteArrayOffer(encoded)
      case ColumnKind.Binary =>
        val values = gather(where, "Binary", cells, levels) { case Cell.Binary(value) =>
          value
        }
        val raw = values.map(_.toArray)
        PlainCodecs.byteArray(valueOut, raw)
        val bounds = bytesBounds(raw)
        minBytes = bounds._1
        maxBytes = bounds._2
        offered = byteArrayOffer(raw)
      case ColumnKind.Uuid =>
        val values = gather(where, "Uuid", cells, levels) { case Cell.Uuid(msb, lsb) =>
          (msb, lsb)
        }
        values.foreach { (msb, lsb) =>
          PlainCodecs.fixed(valueOut, msb, 8)
          PlainCodecs.fixed(valueOut, lsb, 8)
        }
        val bounds = bytesBounds(values.map(uuidBytes))
        minBytes = bounds._1
        maxBytes = bounds._2
      case ColumnKind.Decimal(precision, _) if precision > DecimalRules.MaxPrecision =>
        // The signed 128-bit value, most-significant byte first, without bounds.
        val values = gather(where, s"Decimal($precision)", cells, levels) {
          case Cell.Decimal(found, _, value) if found == precision => (value >> 63, value)
          case Cell.WideDecimal(found, _, value) if found == precision =>
            (Decimal38.highOf(value), value.longValue)
        }
        values.foreach { (high, low) =>
          PlainCodecs.fixed(valueOut, high, 8)
          PlainCodecs.fixed(valueOut, low, 8)
        }
      case ColumnKind.Decimal(precision, _) =>
        val values = gather(where, s"Decimal($precision)", cells, levels) {
          case Cell.Decimal(found, _, value) if found == precision => value
        }
        val physical = ParquetFormat.decimalPhysical(precision)
        if physical == ParquetFormat.TypeInt32 then
          values.foreach(value => PlainCodecs.int32(valueOut, Array(value.toInt)))
          val bounds = intBounds(values)(v => PlainCodecs.statInt32(v.toInt))
          minBytes = bounds._1
          maxBytes = bounds._2
          offered = intOffer(narrowInts(values))
        else
          values.foreach(value => PlainCodecs.int64(valueOut, Array(value)))
          val bounds = intBounds(values)(PlainCodecs.statInt64)
          minBytes = bounds._1
          maxBytes = bounds._2
          offered = longOffer(values)

    if !allowDictionary then offered = None
    EncodedSlice(
      shredded.fold(levels)(_.definitions),
      shredded.fold(Array.empty[Int])(_.repetitions),
      valueOut.toByteArray,
      minBytes,
      maxBytes,
      levels.count(_ == 0),
      offered,
    )

  /**
   * Data page v1 length-prefixes the definition-level section: a four-byte little-endian byte
   * count, then the RLE/bit-packed hybrid runs. The bit width is not stored in the file; both
   * readers derive it from the schema's maximum definition level, which is one for a flat optional
   * leaf. A leaf below a list has its repetition levels first, in the same form. DuckDB and the
   * Parquet specification agree on this layout. Dictionary data pages put a one-byte index width
   * and the RLE indices in the value section.
   */
  private def pageBody(
      leaf: LeafWrite,
      encoded: EncodedSlice,
      values: Array[Byte],
  ): Array[Byte] =
    val body = ByteArrayOutputStream()
    def levels(found: Array[Int], max: Int): Unit =
      if max > 0 then
        val bytes = Rle.encode(found, Rle.widthFor(max + 1))
        PlainCodecs.writeLittleEndianInt(body, bytes.length)
        body.write(bytes)
    levels(encoded.repetitions, leaf.maxRepetition)
    levels(encoded.definitions, leaf.maxDefinition)
    body.write(values)
    body.toByteArray

  /** The v1 data page header for the uncompressed and compressed page payload sizes. */
  private def dataPageHeader(
      numValues: Int,
      uncompressedSize: Int,
      compressedSize: Int,
      encoding: Int,
  ): Array[Byte] =
    val header = ThriftStruct(ByteArrayOutputStream())
    header.intField(1, ParquetFormat.DataPage.toLong)
    header.intField(2, uncompressedSize.toLong)
    header.intField(3, compressedSize.toLong)
    header.structField(5) { data =>
      data.intField(1, numValues.toLong)
      data.intField(2, encoding.toLong)
      data.intField(3, ParquetFormat.Rle.toLong)
      data.intField(4, ParquetFormat.Rle.toLong)
    }
    header.stop()
    header.bytes

  /** A PLAIN dictionary page. `numValues` is the entry count, not the row count. */
  private def dictionaryPageHeader(
      numValues: Int,
      uncompressedSize: Int,
      compressedSize: Int,
  ): Array[Byte] =
    val header = ThriftStruct(ByteArrayOutputStream())
    header.intField(1, ParquetFormat.DictionaryPage.toLong)
    header.intField(2, uncompressedSize.toLong)
    header.intField(3, compressedSize.toLong)
    header.structField(7) { dict =>
      dict.intField(1, numValues.toLong)
      dict.intField(2, ParquetFormat.Plain.toLong)
    }
    header.stop()
    header.bytes

  /** The FileMetaData struct: schema, row count, row groups, and the writer's name. */
  private def footerOf(
      schema: Vector[ColumnField],
      numRows: Long,
      rowGroups: Vector[ParquetMeta.RowGroupMeta],
  ): Array[Byte] =
    val leaves = LeafWrite.leavesOf(schema)
    val metaOut = ByteArrayOutputStream()
    val meta = ThriftStruct(metaOut)
    meta.intField(1, 1L) // version
    meta.listHeader(2, elementsOf(schema.map(_.kind)) + 1, Thrift.StructType)
    meta.listStruct { root =>
      root.textField(4, "schema")
      root.intField(5, schema.length.toLong)
    }
    schema.foreach(field => writeElement(meta, field.name, field.kind))
    meta.longField(3, numRows)
    meta.listHeader(4, rowGroups.length, Thrift.StructType)
    val paths = leaves.map(_.path).toArray
    rowGroups.foreach { group =>
      val groupBytes =
        group.chunks.foldLeft(0L)((acc, chunk) => acc + chunk.totalUncompressedSize)
      meta.listStruct { rowGroup =>
        rowGroup.listHeader(1, group.chunks.length, Thrift.StructType)
        group.chunks.zipWithIndex.foreach { (chunk, column) =>
          rowGroup.listStruct { columnChunk =>
            columnChunk.longField(2, chunk.dataPageOffset) // file_offset, required by the spec
            columnChunk.structField(3) { metaData =>
              metaData.intField(1, chunk.physical.toLong)
              val dictionary = chunk.dictionaryPageOffset.isDefined
              val encodingCount = if dictionary then 3 else 2
              metaData.listHeader(2, encodingCount, Thrift.I32)
              metaData.intElement(ParquetFormat.Plain.toLong)
              metaData.intElement(ParquetFormat.Rle.toLong)
              if dictionary then metaData.intElement(ParquetFormat.RleDictionary.toLong)
              metaData.listHeader(3, paths(column).length, Thrift.Binary)
              paths(column).foreach(metaData.stringElement)
              metaData.intField(4, chunk.codec.toLong)
              metaData.longField(5, chunk.numValues)
              metaData.longField(6, chunk.totalUncompressedSize)
              metaData.longField(7, chunk.totalCompressedSize)
              metaData.longField(9, chunk.dataPageOffset)
              chunk.dictionaryPageOffset.foreach(offset => metaData.longField(11, offset))
              chunk.statistics.foreach { stats =>
                metaData.structField(12) { statistics =>
                  stats.nullCount.foreach(count => statistics.longField(3, count))
                  stats.maxBytes.foreach(bytes => statistics.binaryField(5, bytes))
                  stats.minBytes.foreach(bytes => statistics.binaryField(6, bytes))
                }
              }
            }
            chunk.pageIndex.foreach { index =>
              columnChunk.longField(4, index.offsetOffset)
              columnChunk.intField(5, index.offsetLength.toLong)
              columnChunk.longField(6, index.columnOffset)
              columnChunk.intField(7, index.columnLength.toLong)
            }
          }
        }
        rowGroup.longField(2, groupBytes)
        rowGroup.longField(3, group.numRows)
      }
    }
    meta.textField(6, "scarlet-parquet")
    // One for each leaf and none for the root, or PyArrow refuses the file.
    meta.listHeader(7, leaves.length, Thrift.StructType)
    leaves.foreach { _ =>
      meta.listStruct { order =>
        order.structField(1)(_ => ())
      }
    }
    meta.stop()
    meta.bytes

  private def elementsOf(kinds: Vector[ColumnKind]): Int = kinds.foldLeft(0) { (sum, kind) =>
    sum + (kind match
      case ColumnKind.Struct(fields) => 1 + elementsOf(fields.map(_.kind))
      case ColumnKind.List(element) => 2 + elementsOf(Vector(element))
      case ColumnKind.Map(key, value) => 2 + elementsOf(Vector(key, value))
      case _ => 1)
  }

  /** The schema elements of one column. [[LeafWrite]] has the same names and levels. */
  private def writeElement(
      meta: ThriftStruct,
      name: String,
      kind: ColumnKind,
      repetition: Int = ParquetFormat.RepetitionOptional,
  ): Unit =
    def group(name: String, repetition: Int, children: Int)(annotate: ThriftStruct => Unit): Unit =
      meta.listStruct { element =>
        element.intField(3, repetition.toLong)
        element.textField(4, name)
        element.intField(5, children.toLong)
        annotate(element)
      }
    kind match
      case ColumnKind.Struct(fields) =>
        group(name, repetition, fields.length)(_ => ())
        fields.foreach(field => writeElement(meta, field.name, field.kind))
      case ColumnKind.List(held) =>
        group(name, repetition, 1) { element =>
          element.intField(6, ParquetFormat.ConvertedList.toLong)
          element.unionField(10, ParquetFormat.LogicalList)(_ => ())
        }
        group("list", ParquetFormat.RepetitionRepeated, 1)(_ => ())
        writeElement(meta, "element", held)
      case ColumnKind.Map(key, value) =>
        group(name, repetition, 1) { element =>
          element.intField(6, ParquetFormat.ConvertedMap.toLong)
          element.unionField(10, ParquetFormat.LogicalMap)(_ => ())
        }
        group("key_value", ParquetFormat.RepetitionRepeated, 2)(_ => ())
        writeElement(meta, "key", key, ParquetFormat.RepetitionRequired)
        writeElement(meta, "value", value)
      case leaf =>
        meta.listStruct { element =>
          element.intField(1, physicalOf(leaf).toLong)
          element.intField(3, repetition.toLong)
          element.textField(4, name)
          annotateLeaf(element, leaf)
        }

  private def annotateLeaf(element: ThriftStruct, kind: ColumnKind): Unit = kind match
    case ColumnKind.Utf8 =>
      element.intField(6, ParquetFormat.ConvertedUtf8.toLong)
      element.unionField(10, ParquetFormat.LogicalString)(_ => ())
    case ColumnKind.Decimal(precision, scale) =>
      if precision > DecimalRules.MaxPrecision then element.intField(2, 16)
      element.intField(6, ParquetFormat.ConvertedDecimal.toLong)
      element.intField(7, scale.toLong)
      element.intField(8, precision.toLong)
      element.unionField(10, ParquetFormat.LogicalDecimal) { decimal =>
        decimal.intField(1, scale.toLong)
        decimal.intField(2, precision.toLong)
      }
    case ColumnKind.Date =>
      element.intField(6, ParquetFormat.ConvertedDate.toLong)
    case ColumnKind.Timestamp =>
      element.intField(6, ParquetFormat.ConvertedTimestampMicros.toLong)
      // Without this, readers take the value for an instant in UTC. It has no zone.
      element.unionField(10, ParquetFormat.LogicalTimestamp) { timestamp =>
        timestamp.boolField(1, value = false)
        timestamp.unionField(2, ParquetFormat.TimeUnitMicros)(_ => ())
      }
    case ColumnKind.Time =>
      element.intField(6, ParquetFormat.ConvertedTimeMicros.toLong)
      element.unionField(10, ParquetFormat.LogicalTime) { time =>
        time.boolField(1, value = false)
        time.unionField(2, ParquetFormat.TimeUnitMicros)(_ => ())
      }
    case ColumnKind.Uuid =>
      // A uuid leaf is FIXED(16) annotated with the logical UUID type: the first eight
      // bytes are the most-significant long, the last eight the least-significant, both
      // big-endian.
      element.intField(2, 16)
      element.unionField(10, ParquetFormat.LogicalUuid)(_ => ())
    case _ => ()

  /**
   * Walks the cells of a page: present cells fill `levels` and the gathered values, null cells
   * mark the level absent, anything else refuses by name.
   */
  @SuppressWarnings(Array("org.wartremover.warts.MutableDataStructures"))
  private def gather[A: ClassTag](
      where: String,
      expected: String,
      cells: Vector[Cell],
      levels: Array[Int],
  )(pick: PartialFunction[Cell, A]): Array[A] =
    val values = ArrayBuffer.empty[A]
    cells.iterator.zipWithIndex.foreach { (cell, index) =>
      pick.lift(cell) match
        case Some(value) =>
          levels(index) = 1
          values += value
        case None =>
          cell match
            case Cell.Null => levels(index) = 0
            case other =>
              throw new IllegalArgumentException(s"$where stores $other, expected $expected")
    }
    values.toArray

  private def intBounds[A](values: Array[A])(bound: A => Array[Byte])(implicit
      ordering: Ordering[A],
  ): (Option[Array[Byte]], Option[Array[Byte]]) =
    if values.isEmpty then (None, None)
    else
      val first = values(0)
      val min =
        values.foldLeft(first)((acc, value) => if ordering.lt(value, acc) then value else acc)
      val max =
        values.foldLeft(first)((acc, value) => if ordering.gt(value, acc) then value else acc)
      (Some(bound(min)), Some(bound(max)))

  /** Text bounds compare by UTF-8 bytes, the way the format orders strings. */
  private def textBounds(values: Array[String]): (Option[Array[Byte]], Option[Array[Byte]]) =
    if values.isEmpty then (None, None)
    else
      val encoded = values.map(_.getBytes(StandardCharsets.UTF_8))
      bytesBounds(encoded)

  /** Raw byte bounds compare unsigned, the way the format orders byte arrays. */
  private def bytesBounds(values: Array[Array[Byte]]): (Option[Array[Byte]], Option[Array[Byte]]) =
    if values.isEmpty then (None, None)
    else
      val (min, max) = values.foldLeft((values(0), values(0))) { case ((lo, hi), bytes) =>
        val nextLo = if java.util.Arrays.compareUnsigned(bytes, lo) < 0 then bytes else lo
        val nextHi = if java.util.Arrays.compareUnsigned(bytes, hi) > 0 then bytes else hi
        (nextLo, nextHi)
      }
      (Some(min), Some(max))

  /** The tighter of two physical bounds. Integer kinds compare as signed little-endian values. */
  private def combineBound(
      kind: ColumnKind,
      left: Option[Array[Byte]],
      right: Option[Array[Byte]],
      wantMin: Boolean,
  ): Option[Array[Byte]] = (left, right) match
    case (None, other) => other
    case (other, None) => other
    case (Some(first), Some(second)) =>
      val firstWins =
        if wantMin then boundBefore(kind, first, second) else boundBefore(kind, second, first)
      Some(if firstWins then first else second)

  private def boundBefore(kind: ColumnKind, left: Array[Byte], right: Array[Byte]): Boolean =
    def before(physical: Int): Boolean = signed(physical, left) < signed(physical, right)
    kind match
      case ColumnKind.Int32 | ColumnKind.Date => before(ParquetFormat.TypeInt32)
      case ColumnKind.Int64 | ColumnKind.Timestamp | ColumnKind.Time =>
        before(ParquetFormat.TypeInt64)
      case ColumnKind.Decimal(precision, _) =>
        before(ParquetFormat.decimalPhysical(precision))
      case _ => java.util.Arrays.compareUnsigned(left, right) < 0

  /** A bound shorter than its physical width compares as zero. */
  private def signed(physical: Int, bytes: Array[Byte]): Long =
    ParquetMeta.statLong(physical, bytes).getOrElse(0L)

  /** The FIXED(16) form of a uuid: the most-significant long, then the least-significant. */
  private def uuidBytes(uuid: (Long, Long)): Array[Byte] =
    val out = ByteArrayOutputStream()
    PlainCodecs.fixed(out, uuid._1, 8)
    PlainCodecs.fixed(out, uuid._2, 8)
    out.toByteArray

  /**
   * Past this many distinct values the dictionary page is not worth building. A chunk still falls
   * back to PLAIN when the dictionary plus its indices are not strictly smaller than PLAIN.
   */
  private val MaxDictionaryEntries: Int = 4096

  /**
   * PLAIN values, or the RLE dictionary index section plus the PLAIN dictionary body, when that
   * pair is smaller. The index section is the one-byte bit width the format requires, then the
   * RLE/bit-packed hybrid runs.
   */
  private def selectEncoding(
      plain: Array[Byte],
      offered: Option[(Array[Byte], Array[Int])],
  ): (Array[Byte], Option[(Array[Byte], Int)]) =
    offered match
      case Some((dictPlain, indices)) if indices.nonEmpty && dictPlain.nonEmpty =>
        val entries = maxIndex(indices) + 1
        val width = Rle.widthFor(entries)
        val hybrid = Rle.encode(indices, width)
        val section = new Array[Byte](hybrid.length + 1)
        section(0) = (width & 0xff).toByte
        System.arraycopy(hybrid, 0, section, 1, hybrid.length)
        if dictPlain.length.toLong + section.length.toLong < plain.length.toLong then
          (section, Some((dictPlain, entries)))
        else (plain, None)
      case _ => (plain, None)

  private def maxIndex(indices: Array[Int]): Int =
    indices.foldLeft(0)(math.max)

  private def offer[A](
      values: Array[A],
      dictionary: Array[A] => Option[(Array[A], Array[Int])],
      write: (ByteArrayOutputStream, Array[A]) => Unit,
  ): Option[(Array[Byte], Array[Int])] =
    dictionary(values).map { (entries, indices) =>
      val out = ByteArrayOutputStream()
      write(out, entries)
      (out.toByteArray, indices)
    }

  private def intOffer(values: Array[Int]): Option[(Array[Byte], Array[Int])] =
    offer(
      widenInts(values),
      longDictionary,
      (out, entries) => PlainCodecs.int32(out, narrowInts(entries)),
    )

  private def longOffer(values: Array[Long]): Option[(Array[Byte], Array[Int])] =
    offer(values, longDictionary, (out, entries) => PlainCodecs.int64(out, entries))

  private def byteArrayOffer(values: Array[Array[Byte]]): Option[(Array[Byte], Array[Int])] =
    offer(values, bytesDictionary, (out, entries) => PlainCodecs.byteArray(out, entries))

  private def narrowInts(values: Array[Long]): Array[Int] = values.map(_.toInt)

  private def widenInts(values: Array[Int]): Array[Long] = values.map(_.toLong)

  /**
   * First-seen dictionary indices, or nothing when the column is empty or wider than
   * [[MaxDictionaryEntries]]. Nulls are already absent from `values`.
   */
  private def longDictionary(values: Array[Long]): Option[(Array[Long], Array[Int])] =
    dictionaryOf(values, value => java.lang.Long.valueOf(value))

  /** Byte-array keys compare by content. ISO-8859-1 keeps every byte. */
  private def bytesDictionary(
      values: Array[Array[Byte]],
  ): Option[(Array[Array[Byte]], Array[Int])] =
    dictionaryOf(values, bytes => new String(bytes, StandardCharsets.ISO_8859_1))

  /** `keyOf` decides equality. The stored entry is the first original value for that key. */
  @SuppressWarnings(
    Array("org.wartremover.warts.Var", "org.wartremover.warts.MutableDataStructures"),
  )
  private def dictionaryOf[A: ClassTag](
      values: Array[A],
      keyOf: A => Object,
  ): Option[(Array[A], Array[Int])] =
    val indexOf = new java.util.LinkedHashMap[Object, Integer]()
    val entries = ArrayBuffer.empty[A]
    val indices = new Array[Int](values.length)
    var at = 0
    var tooWide = false
    while at < values.length && !tooWide do
      val key = keyOf(values(at))
      if indexOf.containsKey(key) then indices(at) = indexOf.get(key).intValue
      else if indexOf.size == MaxDictionaryEntries then tooWide = true
      else
        val next = indexOf.size
        val _ = indexOf.put(key, Integer.valueOf(next))
        entries += values(at)
        indices(at) = next
      at += 1
    if tooWide || entries.isEmpty then None else Some((entries.toArray, indices))

  private def physicalOf(kind: ColumnKind): Int = kind match
    case ColumnKind.Unsupported(reason) => UnsupportedColumn.refuse(reason)
    case kind: ColumnKind.Nested => UnsupportedColumn.nested(kind)
    case ColumnKind.Int32 => ParquetFormat.TypeInt32
    case ColumnKind.Int64 => ParquetFormat.TypeInt64
    case ColumnKind.Float64 => ParquetFormat.TypeDouble
    case ColumnKind.Float32 => ParquetFormat.TypeFloat
    case ColumnKind.Bool => ParquetFormat.TypeBoolean
    case ColumnKind.Utf8 => ParquetFormat.TypeByteArray
    case ColumnKind.Decimal(precision, _) => ParquetFormat.decimalPhysical(precision)
    case ColumnKind.Date => ParquetFormat.TypeInt32
    case ColumnKind.Timestamp | ColumnKind.Time => ParquetFormat.TypeInt64
    case ColumnKind.Binary => ParquetFormat.TypeByteArray
    case ColumnKind.Uuid => ParquetFormat.TypeFixed

  private def checkCell(field: ColumnField, cell: Cell): Unit =
    (field.kind, cell) match
      case (ColumnKind.Int32, Cell.Int32(_) | Cell.Null) => ()
      case (ColumnKind.Int64, Cell.Int64(_) | Cell.Null) => ()
      case (ColumnKind.Float64, Cell.Float64(_) | Cell.Null) => ()
      case (ColumnKind.Float32, Cell.Float32(_) | Cell.Null) => ()
      case (ColumnKind.Bool, Cell.Bool(_) | Cell.Null) => ()
      case (ColumnKind.Utf8, Cell.Utf8(_) | Cell.Null) => ()
      case (ColumnKind.Decimal(precision, scale), Cell.Decimal(found, foundScale, _)) =>
        require(
          found == precision && foundScale == scale,
          s"${field.name} stores Decimal($found, $foundScale), the schema expects " +
            s"Decimal($precision, $scale)",
        )
      case (ColumnKind.Decimal(precision, scale), Cell.WideDecimal(found, foundScale, _)) =>
        require(
          found == precision && foundScale == scale,
          s"${field.name} stores Decimal($found, $foundScale), the schema expects " +
            s"Decimal($precision, $scale)",
        )
      case (ColumnKind.Decimal(_, _), Cell.Null) => ()
      case (ColumnKind.Date, Cell.Date(_) | Cell.Null) => ()
      case (ColumnKind.Timestamp, Cell.Timestamp(_) | Cell.Null) => ()
      case (ColumnKind.Binary, Cell.Binary(_) | Cell.Null) => ()
      case (ColumnKind.Uuid, Cell.Uuid(_, _) | Cell.Null) => ()
      case (ColumnKind.Time, Cell.Time(_) | Cell.Null) => ()
      case _ =>
        throw new IllegalArgumentException(s"${field.name} stores $cell, expected ${field.kind}")

end ParquetWriter
