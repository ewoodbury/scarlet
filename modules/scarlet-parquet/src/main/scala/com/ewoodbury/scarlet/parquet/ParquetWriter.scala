package com.ewoodbury.scarlet.parquet

import java.io.{ByteArrayOutputStream, OutputStream}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}

import scala.collection.mutable.ArrayBuffer
import scala.reflect.ClassTag

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.{BinaryBytes, Cell, ColumnField, ColumnKind, Row}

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
 * packing is already denser. The file footer names the type-defined column order. Memory holds the
 * collected rows and the assembled file, which is the writer's documented bound; a row group's
 * page buffers are the only per-group state.
 *
 * The schema comes from the collection's first row, so an empty collection is refused: there is
 * nothing to derive column names and kinds from. Decimals ride INT32 up to precision 9 and INT64
 * above it, the unscaled long the wide representation stores; precision above 18 is refused for
 * the same reason. Dates ride INT32 day counts annotated DATE and timestamps INT64 micros
 * annotated TIMESTAMP_MICROS. Binary columns write bare BYTE_ARRAY values and UUID columns write
 * FIXED_LEN_BYTE_ARRAY(16) values annotated with the logical UUID type (the first eight big-endian
 * bytes are the msb and the last eight the lsb). Time columns are refused by name in this stage.
 */
object ParquetWriter:

  def write(
      collection: Dataset[Row],
      path: Path,
      rowGroupRows: Int = 65536,
      compression: ParquetCompression = ParquetCompression.Uncompressed,
  ): Unit =
    require(rowGroupRows >= 1, s"rowGroupRows $rowGroupRows must be positive")
    val out = Files.newOutputStream(path)
    try write(collection, out, rowGroupRows, compression)
    finally out.close()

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
   * Writes and flushes with `compression`; `out` stays open — the caller owns it.
   */
  def write(
      collection: Dataset[Row],
      out: OutputStream,
      rowGroupRows: Int,
      compression: ParquetCompression,
  ): Unit =
    require(rowGroupRows >= 1, s"rowGroupRows $rowGroupRows must be positive")
    val rows = collection.collect().toVector
    require(
      rows.nonEmpty,
      "cannot write an empty collection: the Parquet schema comes from its first row",
    )
    val distinct = rows.map(_.fields).distinct
    require(distinct.length == 1, "the collection's rows disagree on their schema")
    val schema = distinct.headOption.getOrElse(
      throw new IllegalArgumentException("the collection has no schema"),
    )
    rows.foreach { row =>
      require(
        row.cells.length == schema.length,
        s"a row has ${row.cells.length} cells, the schema has ${schema.length}",
      )
      row.cells.zip(schema).foreach { (cell, field) => checkCell(field, cell) }
    }

    val file = ByteArrayOutputStream()
    file.write(Array[Byte]('P', 'A', 'R', '1'))
    val groups = rows.grouped(rowGroupRows).toVector
    val rowGroups = groups.map { groupRows =>
      val chunks = schema.zipWithIndex.map { (field, column) =>
        writeColumnChunk(file, groupRows, field, column, compression)._2
      }
      ParquetMeta.RowGroupMeta(groupRows.length.toLong, chunks)
    }
    val footer = footerOf(schema, rows.length.toLong, rowGroups)
    file.write(footer)
    val length = footer.length
    file.write(length & 0xff)
    file.write((length >>> 8) & 0xff)
    file.write((length >>> 16) & 0xff)
    file.write((length >>> 24) & 0xff)
    file.write(Array[Byte]('P', 'A', 'R', '1'))
    out.write(file.toByteArray)
    out.flush()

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
      file: ByteArrayOutputStream,
      groupRows: Vector[Row],
      field: ColumnField,
      column: Int,
      compression: ParquetCompression,
  ): (String, ParquetMeta.ColumnChunkMeta) =
    val where = s"column '${field.name}'"
    val split = groupRows.length > PlainPageRows
    val slices = if split then groupRows.grouped(PlainPageRows).toVector else Vector(groupRows)
    var compressedTotal = 0L
    var uncompressedTotal = 0L
    var dictionaryOffset = Option.empty[Long]
    var dataPageOffset = 0L
    var nullCount = 0
    var chunkMin = Option.empty[Array[Byte]]
    var chunkMax = Option.empty[Array[Byte]]
    val locations = ArrayBuffer.empty[ParquetMeta.PageLocation]
    val pageStats = ArrayBuffer.empty[ParquetMeta.PageStats]
    var firstRow = 0L
    slices.zipWithIndex.foreach { (slice, sliceIndex) =>
      val encoded = encodeSlice(where, slice, field, column, allowDictionary = !split)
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
          val offset = file.size().toLong
          file.write(dictHeader)
          file.write(compressedDict)
          compressedTotal += dictHeader.length + compressedDict.length
          uncompressedTotal += dictHeader.length + dictPlain.length
          offset
        }
      val encoding =
        if dictionary.isDefined then ParquetFormat.RleDictionary else ParquetFormat.Plain
      val uncompressedBody = pageBody(encoded.levels, valueBytes)
      val compressedBody =
        ParquetCompressionCodecs.compress(compression.codecId, uncompressedBody, where)
      val header =
        dataPageHeader(slice.length, uncompressedBody.length, compressedBody.length, encoding)
      val offset = file.size().toLong
      if sliceIndex == 0 then dataPageOffset = offset
      file.write(header)
      file.write(compressedBody)
      val pageBytes = header.length + compressedBody.length
      compressedTotal += pageBytes
      uncompressedTotal += header.length + uncompressedBody.length
      val _ = locations.addOne(
        ParquetMeta.PageLocation(offset, pageBytes, firstRow),
      )
      val nullPage = encoded.nullCount == slice.length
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
    val columnAt = file.size().toLong
    file.write(columnBytes)
    val offsetAt = file.size().toLong
    file.write(offsetBytes)
    (
      field.name,
      ParquetMeta.ColumnChunkMeta(
        physicalOf(field.kind),
        compression.codecId,
        groupRows.length.toLong,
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
      ),
    )

  private final case class EncodedSlice(
      levels: Array[Int],
      plain: Array[Byte],
      minBytes: Option[Array[Byte]],
      maxBytes: Option[Array[Byte]],
      nullCount: Int,
      offered: Option[(Array[Byte], Array[Int])],
  )

  /** The PLAIN values, bounds, and optional dictionary offer for one page of rows. */
  @SuppressWarnings(
    Array("org.wartremover.warts.Var", "org.wartremover.warts.MutableDataStructures"),
  )
  private def encodeSlice(
      where: String,
      groupRows: Vector[Row],
      field: ColumnField,
      column: Int,
      allowDictionary: Boolean,
  ): EncodedSlice =
    val levels = new Array[Int](groupRows.length)
    val valueOut = ByteArrayOutputStream()
    var minBytes = Option.empty[Array[Byte]]
    var maxBytes = Option.empty[Array[Byte]]
    var offered = Option.empty[(Array[Byte], Array[Int])]
    field.kind match
      case ColumnKind.Int32 | ColumnKind.Date =>
        val expected = if field.kind == ColumnKind.Date then "Date" else "Int32"
        val values = gather(where, expected, groupRows, column, levels) {
          case Cell.Int32(value) => value
          case Cell.Date(value) => value
        }
        PlainCodecs.int32(valueOut, values)
        val bounds = intBounds(values)(PlainCodecs.statInt32)
        minBytes = bounds._1
        maxBytes = bounds._2
        offered = intOffer(values)
      case ColumnKind.Int64 | ColumnKind.Timestamp =>
        val expected = if field.kind == ColumnKind.Timestamp then "Timestamp" else "Int64"
        val values = gather(where, expected, groupRows, column, levels) {
          case Cell.Int64(value) => value
          case Cell.Timestamp(value) => value
        }
        PlainCodecs.int64(valueOut, values)
        val bounds = intBounds(values)(PlainCodecs.statInt64)
        minBytes = bounds._1
        maxBytes = bounds._2
        offered = longOffer(values)
      case ColumnKind.Float64 =>
        val values = gather(where, "Float64", groupRows, column, levels) {
          case Cell.Float64(value) => value
        }
        PlainCodecs.double(valueOut, values)
      case ColumnKind.Float32 =>
        val values = gather(where, "Float32", groupRows, column, levels) {
          case Cell.Float32(value) => value
        }
        PlainCodecs.float(valueOut, values)
      case ColumnKind.Bool =>
        val values = gather(where, "Bool", groupRows, column, levels) { case Cell.Bool(value) =>
          value
        }
        PlainCodecs.bool(valueOut, values)
      case ColumnKind.Utf8 =>
        val values = gather(where, "Utf8", groupRows, column, levels) { case Cell.Utf8(value) =>
          value
        }
        val encoded = values.map(_.getBytes(StandardCharsets.UTF_8))
        PlainCodecs.byteArray(valueOut, encoded)
        val bounds = textBounds(values)
        minBytes = bounds._1
        maxBytes = bounds._2
        offered = byteArrayOffer(encoded)
      case ColumnKind.Time =>
        throw new IllegalArgumentException(s"$where is a TIME, which this writer does not map")
      case ColumnKind.Binary =>
        val values = gather(where, "Binary", groupRows, column, levels) {
          case Cell.Binary(value) => value
        }
        val raw = values.map(_.toArray)
        PlainCodecs.byteArray(valueOut, raw)
        val bounds = bytesBounds(raw)
        minBytes = bounds._1
        maxBytes = bounds._2
        offered = byteArrayOffer(raw)
      case ColumnKind.Uuid =>
        val values = gather(where, "Uuid", groupRows, column, levels) { case Cell.Uuid(msb, lsb) =>
          (msb, lsb)
        }
        values.foreach { (msb, lsb) =>
          PlainCodecs.fixed(valueOut, msb, 8)
          PlainCodecs.fixed(valueOut, lsb, 8)
        }
        val bounds = bytesBounds(values.map(uuidBytes))
        minBytes = bounds._1
        maxBytes = bounds._2
      case ColumnKind.Decimal(precision, _) =>
        val values = gather(where, s"Decimal($precision)", groupRows, column, levels) {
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
      levels,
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
   * leaf. DuckDB and the Parquet specification agree on this layout. Dictionary data pages put a
   * one-byte index width and the RLE indices in the value section.
   */
  private def pageBody(levels: Array[Int], values: Array[Byte]): Array[Byte] =
    val levelsBytes = Rle.encode(levels, 1)
    val body = ByteArrayOutputStream()
    body.write(levelsBytes.length & 0xff)
    body.write((levelsBytes.length >>> 8) & 0xff)
    body.write((levelsBytes.length >>> 16) & 0xff)
    body.write((levelsBytes.length >>> 24) & 0xff)
    body.write(levelsBytes)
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
    val metaOut = ByteArrayOutputStream()
    val meta = ThriftStruct(metaOut)
    meta.intField(1, 1L) // version
    meta.listHeader(2, schema.length + 1, Thrift.StructType)
    meta.listStruct { root =>
      root.textField(4, "schema")
      root.intField(5, schema.length.toLong)
    }
    schema.foreach { field =>
      meta.listStruct { element =>
        element.intField(1, physicalOf(field.kind).toLong)
        element.intField(3, ParquetFormat.RepetitionOptional.toLong)
        element.textField(4, field.name)
        field.kind match
          case ColumnKind.Utf8 =>
            element.intField(6, ParquetFormat.ConvertedUtf8.toLong)
            element.unionField(10, ParquetFormat.LogicalString)(_ => ())
          case ColumnKind.Decimal(precision, scale) =>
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
          case ColumnKind.Uuid =>
            // A uuid leaf is FIXED(16) annotated with the logical UUID type: the first eight
            // bytes are the most-significant long, the last eight the least-significant, both
            // big-endian.
            element.intField(2, 16)
            element.unionField(10, ParquetFormat.LogicalUuid)(_ => ())
          case _ => ()
      }
    }
    meta.longField(3, numRows)
    meta.listHeader(4, rowGroups.length, Thrift.StructType)
    val nameArray = schema.map(_.name).toArray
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
              metaData.listHeader(3, 1, Thrift.Binary)
              metaData.stringElement(nameArray(column))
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
    val orderCount = schema.length + 1
    meta.listHeader(7, orderCount, Thrift.StructType)
    (0 until orderCount).foreach { _ =>
      meta.listStruct { order =>
        order.structField(1)(_ => ())
      }
    }
    meta.stop()
    meta.bytes

  /**
   * Walks the group's rows: present cells fill `levels` and the gathered values, null cells mark
   * the level absent, anything else refuses by name.
   */
  @SuppressWarnings(Array("org.wartremover.warts.MutableDataStructures"))
  private def gather[A: ClassTag](
      where: String,
      expected: String,
      rows: Vector[Row],
      column: Int,
      levels: Array[Int],
  )(pick: PartialFunction[Cell, A]): Array[A] =
    val values = ArrayBuffer.empty[A]
    rows.zipWithIndex.foreach { (row, index) =>
      val cell = row.cells
        .lift(column)
        .getOrElse(
          throw new IllegalArgumentException(s"$where: row has no column $column"),
        )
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
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def bytesBounds(values: Array[Array[Byte]]): (Option[Array[Byte]], Option[Array[Byte]]) =
    if values.isEmpty then (None, None)
    else
      var min = values(0)
      var max = values(0)
      values.foreach { bytes =>
        if compareBytes(bytes, min) < 0 then min = bytes
        if compareBytes(bytes, max) > 0 then max = bytes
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
    kind match
      case ColumnKind.Int32 | ColumnKind.Date => signedInt(left) < signedInt(right)
      case ColumnKind.Int64 | ColumnKind.Timestamp => signedLong(left) < signedLong(right)
      case ColumnKind.Decimal(precision, _) =>
        if ParquetFormat.decimalPhysical(precision) == ParquetFormat.TypeInt32 then
          signedInt(left) < signedInt(right)
        else signedLong(left) < signedLong(right)
      case _ => compareBytes(left, right) < 0

  private def signedInt(bytes: Array[Byte]): Int =
    if bytes.length < 4 then 0
    else
      (bytes(0) & 0xff) | ((bytes(1) & 0xff) << 8) | ((bytes(2) & 0xff) << 16) |
        ((bytes(3) & 0xff) << 24)

  private def signedLong(bytes: Array[Byte]): Long =
    bytes.take(8).zipWithIndex.foldLeft(0L) { (acc, pair) =>
      acc | ((pair._1 & 0xff).toLong << (8 * pair._2))
    }

  /** The FIXED(16) form of a uuid: the most-significant long, then the least-significant. */
  private def uuidBytes(uuid: (Long, Long)): Array[Byte] =
    val out = ByteArrayOutputStream()
    PlainCodecs.fixed(out, uuid._1, 8)
    PlainCodecs.fixed(out, uuid._2, 8)
    out.toByteArray

  /** One forward pass with running comparison state; the `var`s are the scan itself. */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def compareBytes(a: Array[Byte], b: Array[Byte]): Int =
    val limit = math.min(a.length, b.length)
    var index = 0
    var result = 0
    while index < limit && result == 0 do
      result = (a(index) & 0xff) - (b(index) & 0xff)
      index += 1
    if result != 0 then result else a.length - b.length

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

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def maxIndex(indices: Array[Int]): Int =
    var max = 0
    var at = 0
    while at < indices.length do
      if indices(at) > max then max = indices(at)
      at += 1
    max

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def intOffer(values: Array[Int]): Option[(Array[Byte], Array[Int])] =
    longDictionary(widenInts(values)).map { (entries, indices) =>
      val narrow = new Array[Int](entries.length)
      var at = 0
      while at < entries.length do
        narrow(at) = entries(at).toInt
        at += 1
      val out = ByteArrayOutputStream()
      PlainCodecs.int32(out, narrow)
      (out.toByteArray, indices)
    }

  private def longOffer(values: Array[Long]): Option[(Array[Byte], Array[Int])] =
    longDictionary(values).map { (entries, indices) =>
      val out = ByteArrayOutputStream()
      PlainCodecs.int64(out, entries)
      (out.toByteArray, indices)
    }

  private def byteArrayOffer(values: Array[Array[Byte]]): Option[(Array[Byte], Array[Int])] =
    bytesDictionary(values).map { (entries, indices) =>
      val out = ByteArrayOutputStream()
      PlainCodecs.byteArray(out, entries)
      (out.toByteArray, indices)
    }

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def narrowInts(values: Array[Long]): Array[Int] =
    val narrow = new Array[Int](values.length)
    var at = 0
    while at < values.length do
      narrow(at) = values(at).toInt
      at += 1
    narrow

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def widenInts(values: Array[Int]): Array[Long] =
    val wide = new Array[Long](values.length)
    var at = 0
    while at < values.length do
      wide(at) = values(at).toLong
      at += 1
    wide

  /**
   * First-seen dictionary indices, or nothing when the column is empty or wider than
   * [[MaxDictionaryEntries]]. Nulls are already absent from `values`.
   */
  @SuppressWarnings(
    Array("org.wartremover.warts.Var", "org.wartremover.warts.MutableDataStructures"),
  )
  private def longDictionary(values: Array[Long]): Option[(Array[Long], Array[Int])] =
    val indexOf = new java.util.LinkedHashMap[java.lang.Long, Integer]()
    val indices = new Array[Int](values.length)
    var at = 0
    var tooWide = false
    while at < values.length && !tooWide do
      val key = java.lang.Long.valueOf(values(at))
      if indexOf.containsKey(key) then indices(at) = indexOf.get(key).intValue
      else if indexOf.size == MaxDictionaryEntries then tooWide = true
      else
        val next = indexOf.size
        val _ = indexOf.put(key, Integer.valueOf(next))
        indices(at) = next
      at += 1
    if tooWide || indexOf.isEmpty then None
    else
      val entries = new Array[Long](indexOf.size)
      val iterator = indexOf.entrySet.iterator
      while iterator.hasNext do
        val entry = iterator.next
        entries(entry.getValue.intValue) = entry.getKey.longValue
      Some((entries, indices))

  /** Byte-array keys compare by content. ISO-8859-1 keeps every byte and round-trips. */
  @SuppressWarnings(
    Array("org.wartremover.warts.Var", "org.wartremover.warts.MutableDataStructures"),
  )
  private def bytesDictionary(
      values: Array[Array[Byte]],
  ): Option[(Array[Array[Byte]], Array[Int])] =
    val indexOf = new java.util.LinkedHashMap[String, Integer]()
    val indices = new Array[Int](values.length)
    var at = 0
    var tooWide = false
    while at < values.length && !tooWide do
      val key = new String(values(at), StandardCharsets.ISO_8859_1)
      if indexOf.containsKey(key) then indices(at) = indexOf.get(key).intValue
      else if indexOf.size == MaxDictionaryEntries then tooWide = true
      else
        val next = indexOf.size
        val _ = indexOf.put(key, Integer.valueOf(next))
        indices(at) = next
      at += 1
    if tooWide || indexOf.isEmpty then None
    else
      val entries = new Array[Array[Byte]](indexOf.size)
      val iterator = indexOf.entrySet.iterator
      while iterator.hasNext do
        val entry = iterator.next
        entries(entry.getValue.intValue) = entry.getKey.getBytes(StandardCharsets.ISO_8859_1)
      Some((entries, indices))

  private def physicalOf(kind: ColumnKind): Int = kind match
    case ColumnKind.Int32 => ParquetFormat.TypeInt32
    case ColumnKind.Int64 => ParquetFormat.TypeInt64
    case ColumnKind.Float64 => ParquetFormat.TypeDouble
    case ColumnKind.Float32 => ParquetFormat.TypeFloat
    case ColumnKind.Bool => ParquetFormat.TypeBoolean
    case ColumnKind.Utf8 => ParquetFormat.TypeByteArray
    case ColumnKind.Decimal(precision, _) => ParquetFormat.decimalPhysical(precision)
    case ColumnKind.Date => ParquetFormat.TypeInt32
    case ColumnKind.Timestamp => ParquetFormat.TypeInt64
    case ColumnKind.Binary => ParquetFormat.TypeByteArray
    case ColumnKind.Uuid => ParquetFormat.TypeFixed
    case ColumnKind.Time =>
      throw new IllegalArgumentException("a TIME column has no Parquet physical type")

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
      case (ColumnKind.Decimal(_, _), Cell.Null) => ()
      case (ColumnKind.Date, Cell.Date(_) | Cell.Null) => ()
      case (ColumnKind.Timestamp, Cell.Timestamp(_) | Cell.Null) => ()
      case (ColumnKind.Binary, Cell.Binary(_) | Cell.Null) => ()
      case (ColumnKind.Uuid, Cell.Uuid(_, _) | Cell.Null) => ()
      case (ColumnKind.Time, _) =>
        throw new IllegalArgumentException(
          s"column '${field.name}' is a TIME, which this writer does not map",
        )
      case _ =>
        throw new IllegalArgumentException(s"${field.name} stores $cell, expected ${field.kind}")

end ParquetWriter
