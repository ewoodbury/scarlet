package com.ewoodbury.scarlet.parquet

import java.io.{ByteArrayOutputStream, OutputStream}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}

import scala.collection.mutable.ArrayBuffer
import scala.reflect.ClassTag

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.{BinaryBytes, Cell, ColumnField, ColumnKind, WideRow}

/**
 * The Parquet writer: it collects the rows in partition order and writes a PLAIN-encoded file with
 * every column OPTIONAL, definition levels RLE-encoded, one data page per column per row group,
 * optional page compression ([[ParquetCompression]]; the default is uncompressed), and per-column
 * statistics (null count everywhere, min/max for the ordered integer-like and text kinds; float
 * and boolean columns carry no bound, since PLAIN statistics for them have no agreed NaN and bit
 * semantics). Memory holds the collected rows and the assembled file, which is the writer's
 * documented bound; a row group's page buffers are the only per-group state.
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
      collection: DistCollection[WideRow],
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
      collection: DistCollection[WideRow],
      out: OutputStream,
      rowGroupRows: Int,
  ): Unit =
    write(collection, out, rowGroupRows, ParquetCompression.Uncompressed)

  /**
   * Writes and flushes with `compression`; `out` stays open — the caller owns it.
   */
  def write(
      collection: DistCollection[WideRow],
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

  /**
   * One row group's column chunk: the levels and values page, and the chunk's metadata. The
   * running bounds and the gather buffer are the method's only mutable state.
   */
  @SuppressWarnings(
    Array("org.wartremover.warts.Var", "org.wartremover.warts.MutableDataStructures"),
  )
  private def writeColumnChunk(
      file: ByteArrayOutputStream,
      groupRows: Vector[WideRow],
      field: ColumnField,
      column: Int,
      compression: ParquetCompression,
  ): (String, ParquetMeta.ColumnChunkMeta) =
    val where = s"column '${field.name}'"
    val levels = new Array[Int](groupRows.length)
    val valueOut = ByteArrayOutputStream()
    var minBytes = Option.empty[Array[Byte]]
    var maxBytes = Option.empty[Array[Byte]]
    field.kind match
      case ColumnKind.Int32 =>
        val values = gather(where, "Int32", groupRows, column, levels, int32Pick)
        PlainCodecs.int32(valueOut, values)
        val bounds = intBounds(values)(PlainCodecs.statInt32)
        minBytes = bounds._1
        maxBytes = bounds._2
      case ColumnKind.Int64 =>
        val values = gather(where, "Int64", groupRows, column, levels, int64Pick)
        PlainCodecs.int64(valueOut, values)
        val bounds = intBounds(values)(PlainCodecs.statInt64)
        minBytes = bounds._1
        maxBytes = bounds._2
      case ColumnKind.Float64 =>
        val values = gather(where, "Float64", groupRows, column, levels, doublePick)
        PlainCodecs.double(valueOut, values)
      case ColumnKind.Float32 =>
        val values = gather(where, "Float32", groupRows, column, levels, floatPick)
        PlainCodecs.float(valueOut, values)
      case ColumnKind.Bool =>
        val values = gather(where, "Bool", groupRows, column, levels, boolPick)
        PlainCodecs.bool(valueOut, values)
      case ColumnKind.Utf8 =>
        val values = gather(where, "Utf8", groupRows, column, levels, textPick)
        PlainCodecs.byteArray(valueOut, values.map(_.getBytes(StandardCharsets.UTF_8)))
        val bounds = textBounds(values)
        minBytes = bounds._1
        maxBytes = bounds._2
      case ColumnKind.Date =>
        val values = gather(where, "Date", groupRows, column, levels, datePick)
        PlainCodecs.int32(valueOut, values)
        val bounds = intBounds(values)(PlainCodecs.statInt32)
        minBytes = bounds._1
        maxBytes = bounds._2
      case ColumnKind.Timestamp =>
        val values = gather(where, "Timestamp", groupRows, column, levels, timestampPick)
        PlainCodecs.int64(valueOut, values)
        val bounds = intBounds(values)(PlainCodecs.statInt64)
        minBytes = bounds._1
        maxBytes = bounds._2
      case ColumnKind.Time =>
        throw new IllegalArgumentException(s"$where is a TIME, which this writer does not map")
      case ColumnKind.Binary =>
        val values = gather(where, "Binary", groupRows, column, levels, binaryPick)
        val raw = values.map(_.toArray)
        PlainCodecs.byteArray(valueOut, raw)
        val bounds = bytesBounds(raw)
        minBytes = bounds._1
        maxBytes = bounds._2
      case ColumnKind.Uuid =>
        val values = gather(where, "Uuid", groupRows, column, levels, uuidPick)
        values.foreach { (msb, lsb) =>
          PlainCodecs.fixed(valueOut, msb, 8)
          PlainCodecs.fixed(valueOut, lsb, 8)
        }
        val bounds = bytesBounds(values.map(uuidBytes))
        minBytes = bounds._1
        maxBytes = bounds._2
      case ColumnKind.Decimal(precision, _) =>
        val values =
          gather(where, s"Decimal($precision)", groupRows, column, levels, decimalPick(precision))
        val physical = ParquetFormat.decimalPhysical(precision)
        if physical == ParquetFormat.TypeInt32 then
          values.foreach(value => PlainCodecs.int32(valueOut, Array(value.toInt)))
          val bounds = intBounds(values)(v => PlainCodecs.statInt32(v.toInt))
          minBytes = bounds._1
          maxBytes = bounds._2
        else
          values.foreach(value => PlainCodecs.int64(valueOut, Array(value)))
          val bounds = intBounds(values)(PlainCodecs.statInt64)
          minBytes = bounds._1
          maxBytes = bounds._2

    val nullCount = levels.count(_ == 0)
    val body = ByteArrayOutputStream()
    // Data page v1 length-prefixes the definition-level section: a four-byte little-endian byte
    // count, then the RLE/bit-packed hybrid runs. The bit width is not stored in the file; both
    // readers derive it from the schema's maximum definition level, which is one for a flat
    // optional leaf. DuckDB and the Parquet specification agree on this layout.
    val levelsBytes = Rle.encode(levels, 1)
    body.write(levelsBytes.length & 0xff)
    body.write((levelsBytes.length >>> 8) & 0xff)
    body.write((levelsBytes.length >>> 16) & 0xff)
    body.write((levelsBytes.length >>> 24) & 0xff)
    body.write(levelsBytes)
    body.write(valueOut.toByteArray)
    val uncompressedBody = body.toByteArray
    val compressedBody =
      ParquetCompressionCodecs.compress(compression.codecId, uncompressedBody, where)
    val header = dataPageHeader(groupRows.length, uncompressedBody.length, compressedBody.length)
    val dataPageOffset = file.size().toLong
    file.write(header)
    file.write(compressedBody)
    val compressedTotal = (header.length + compressedBody.length).toLong
    val uncompressedTotal = (header.length + uncompressedBody.length).toLong
    (
      field.name,
      ParquetMeta.ColumnChunkMeta(
        physicalOf(field.kind),
        compression.codecId,
        groupRows.length.toLong,
        uncompressedTotal,
        compressedTotal,
        dataPageOffset,
        None,
        Some(
          ParquetMeta.ChunkStatistics(
            Some(nullCount.toLong),
            minBytes,
            maxBytes,
          ),
        ),
      ),
    )

  /** The v1 data page header for the uncompressed and compressed page payload sizes. */
  private def dataPageHeader(
      numValues: Int,
      uncompressedSize: Int,
      compressedSize: Int,
  ): Array[Byte] =
    val header = ThriftStruct(ByteArrayOutputStream())
    header.intField(1, ParquetFormat.DataPage.toLong)
    header.intField(2, uncompressedSize.toLong)
    header.intField(3, compressedSize.toLong)
    header.structField(5) { data =>
      data.intField(1, numValues.toLong)
      data.intField(2, ParquetFormat.Plain.toLong)
      data.intField(3, ParquetFormat.Rle.toLong)
      data.intField(4, ParquetFormat.Rle.toLong)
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
              metaData.listHeader(2, 2, Thrift.I32)
              metaData.intElement(ParquetFormat.Plain.toLong)
              metaData.intElement(ParquetFormat.Rle.toLong)
              metaData.listHeader(3, 1, Thrift.Binary)
              metaData.stringElement(nameArray(column))
              metaData.intField(4, chunk.codec.toLong)
              metaData.longField(5, chunk.numValues)
              metaData.longField(6, chunk.totalUncompressedSize)
              metaData.longField(7, chunk.totalCompressedSize)
              metaData.longField(9, chunk.dataPageOffset)
              chunk.statistics.foreach { stats =>
                metaData.structField(12) { statistics =>
                  stats.nullCount.foreach(count => statistics.longField(3, count))
                  stats.maxBytes.foreach(bytes => statistics.binaryField(5, bytes))
                  stats.minBytes.foreach(bytes => statistics.binaryField(6, bytes))
                }
              }
            }
          }
        }
        rowGroup.longField(2, groupBytes)
        rowGroup.longField(3, group.numRows)
      }
    }
    meta.textField(6, "scarlet-parquet")
    meta.stop()
    meta.bytes

  private def int32Pick(cell: Cell): Option[Int] = cell match
    case Cell.Int32(value) => Some(value)
    case _ => None

  private def int64Pick(cell: Cell): Option[Long] = cell match
    case Cell.Int64(value) => Some(value)
    case _ => None

  private def datePick(cell: Cell): Option[Int] = cell match
    case Cell.Date(value) => Some(value)
    case _ => None

  private def timestampPick(cell: Cell): Option[Long] = cell match
    case Cell.Timestamp(value) => Some(value)
    case _ => None

  private def doublePick(cell: Cell): Option[Double] = cell match
    case Cell.Float64(value) => Some(value)
    case _ => None

  private def floatPick(cell: Cell): Option[Float] = cell match
    case Cell.Float32(value) => Some(value)
    case _ => None

  private def boolPick(cell: Cell): Option[Boolean] = cell match
    case Cell.Bool(value) => Some(value)
    case _ => None

  private def textPick(cell: Cell): Option[String] = cell match
    case Cell.Utf8(value) => Some(value)
    case _ => None

  private def binaryPick(cell: Cell): Option[BinaryBytes] = cell match
    case Cell.Binary(value) => Some(value)
    case _ => None

  private def uuidPick(cell: Cell): Option[(Long, Long)] = cell match
    case Cell.Uuid(msb, lsb) => Some((msb, lsb))
    case _ => None

  private def decimalPick(precision: Int): Cell => Option[Long] = cell =>
    cell match
      case Cell.Decimal(found, _, value) if found == precision => Some(value)
      case _ => None

  /**
   * Walks the group's rows: present cells fill `levels` and the gathered values, null cells mark
   * the level absent, anything else refuses by name.
   */
  @SuppressWarnings(Array("org.wartremover.warts.MutableDataStructures"))
  private def gather[A: ClassTag](
      where: String,
      expected: String,
      rows: Vector[WideRow],
      column: Int,
      levels: Array[Int],
      pick: Cell => Option[A],
  ): Array[A] =
    val values = ArrayBuffer.empty[A]
    rows.zipWithIndex.foreach { (row, index) =>
      val cells = row.cells.toArray
      val cell = cells(column)
      pick(cell) match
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

  /**
   * Text bounds compare by UTF-8 bytes, the way the format orders strings. The running min and max
   * are `var`s because one pass over the encoded values is the whole point.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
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
