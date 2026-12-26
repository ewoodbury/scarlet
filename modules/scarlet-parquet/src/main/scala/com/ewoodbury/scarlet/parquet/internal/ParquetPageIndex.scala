package com.ewoodbury.scarlet.parquet.internal

import java.io.ByteArrayOutputStream

/** Page headers and the column/offset page indexes, parsed and written apart from the footer. */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[parquet] object ParquetPageIndex:

  /** A compact list header: the size nibble (or a raw varint past 14) and the element kind. */
  def listHeader(reader: ThriftReader): (Int, Int) =
    val b = reader.fieldHeader()
    require(b != 0, "a Parquet metadata list header is missing")
    val nibble = (b >>> 4) & 0x0f
    val size = if nibble == 15 then reader.varInt().toInt else nibble
    (size, b & 0x0f)

  /** Parses one page header at the reader's position; the caller reads a fresh reader per page. */
  def parsePageHeader(reader: ThriftReader): ParquetMeta.PageHeaderInfo =
    var pageType = -1
    var compressedSize = 0
    var uncompressedSize = 0
    var numValues = 0
    var encoding = ParquetFormat.Plain
    reader.eachField { header =>
      reader.fieldId(header) match
        case 1 => pageType = reader.zigZagInt()
        case 2 => uncompressedSize = reader.zigZagInt()
        case 3 => compressedSize = reader.zigZagInt()
        case 5 =>
          val (values, enc) = ParquetMeta.nested(reader)(parseDataPageHeaderFields)
          numValues = values
          encoding = enc
        case 7 =>
          // DictionaryPageHeader: num_values; the dictionary itself is PLAIN.
          numValues = ParquetMeta.nested(reader)(parseDataPageHeaderFields)._1
        case other => reader.skip(other & 0x0f)
    }
    ParquetMeta.PageHeaderInfo(
      pageType,
      compressedSize,
      uncompressedSize,
      numValues,
      encoding,
      reader.position,
    )

  /** The num_values and encoding fields shared by the data and dictionary page headers. */
  private def parseDataPageHeaderFields(reader: ThriftReader): (Int, Int) =
    var numValues = 0
    var encoding = ParquetFormat.Plain
    reader.eachField { header =>
      reader.fieldId(header) match
        case 1 => numValues = reader.zigZagInt()
        case 2 => encoding = reader.zigZagInt()
        case other => reader.skip(other & 0x0f)
    }
    (numValues, encoding)

  /** The integer statistics bound, or none when the bytes are not that physical type. */
  def statLong(physical: Int, bytes: Array[Byte]): Option[Long] = physical match
    case ParquetFormat.TypeInt32 =>
      if bytes.length < 4 then None
      else Some(Cursor(bytes, 0).littleEndian(4).toInt.toLong)
    case ParquetFormat.TypeInt64 =>
      if bytes.isEmpty then None
      else Some(Cursor(bytes, 0).littleEndian(math.min(bytes.length, 8)))
    case ParquetFormat.TypeFixed =>
      if bytes.isEmpty || bytes.length > 8 then None
      else Some(PlainCodecs.readFixedLong(Cursor(bytes, 0), bytes.length))
    case _ => None

  /**
   * ColumnIndex bytes. Boundary order is UNORDERED; null counts are written when every page has
   * one.
   */
  def columnIndexBytes(pages: Vector[ParquetMeta.PageStats]): Array[Byte] =
    val out = ByteArrayOutputStream()
    val thrift = ThriftStruct(out)
    thrift.listHeader(1, pages.length, Thrift.BooleanTrue)
    pages.foreach(page => thrift.byteElement(if page.nullPage then 1 else 0))
    thrift.listHeader(2, pages.length, Thrift.Binary)
    pages.foreach(page => thrift.binaryElement(page.min))
    thrift.listHeader(3, pages.length, Thrift.Binary)
    pages.foreach(page => thrift.binaryElement(page.max))
    thrift.intField(4, 0L)
    val counts = pages.flatMap(_.nullCount)
    if counts.length == pages.length then
      thrift.listHeader(5, counts.length, Thrift.I64)
      counts.foreach(count => thrift.intElement(count))
    thrift.stop()
    thrift.bytes

  /** OffsetIndex bytes. Each location's compressed size includes its page header. */
  def offsetIndexBytes(pages: Vector[ParquetMeta.PageLocation]): Array[Byte] =
    val out = ByteArrayOutputStream()
    val thrift = ThriftStruct(out)
    thrift.listHeader(1, pages.length, Thrift.StructType)
    pages.foreach { page =>
      thrift.listStruct { location =>
        location.longField(1, page.offset)
        location.intField(2, page.compressedSize.toLong)
        location.longField(3, page.firstRow)
      }
    }
    thrift.stop()
    thrift.bytes

  def parseColumnIndex(bytes: Array[Byte]): Vector[ParquetMeta.PageStats] =
    val reader = ThriftReader(bytes)
    var nullPages = Vector.empty[Boolean]
    var mins = Vector.empty[Array[Byte]]
    var maxs = Vector.empty[Array[Byte]]
    var nullCounts = Option.empty[Vector[Long]]
    reader.eachField { header =>
      reader.fieldId(header) match
        case 1 => nullPages = readBoolList(reader)
        case 2 => mins = readBinaryList(reader)
        case 3 => maxs = readBinaryList(reader)
        case 4 => val _ = reader.zigZagInt()
        case 5 => nullCounts = Some(readLongList(reader))
        case _ => reader.skip(header & 0x0f)
    }
    if mins.length != nullPages.length || maxs.length != nullPages.length then
      throw new IllegalArgumentException("the column index pages disagree on their length")
    nullCounts.foreach { counts =>
      if counts.length != nullPages.length then
        throw new IllegalArgumentException("the column index null counts disagree on their length")
    }
    nullPages.zip(mins.zip(maxs)).zipWithIndex.map { case ((nullPage, (min, max)), index) =>
      ParquetMeta.PageStats(nullPage, min, max, nullCounts.flatMap(_.lift(index)))
    }

  def parseOffsetIndex(bytes: Array[Byte]): Vector[ParquetMeta.PageLocation] =
    val reader = ThriftReader(bytes)
    var pages = Vector.empty[ParquetMeta.PageLocation]
    reader.eachField { header =>
      reader.fieldId(header) match
        case 1 => pages = readPageLocations(reader)
        case _ => reader.skip(header & 0x0f)
    }
    pages

  private def readBoolList(reader: ThriftReader): Vector[Boolean] =
    val (size, kind) = listHeader(reader)
    require(
      kind == Thrift.BooleanTrue || kind == Thrift.BooleanFalse || kind == Thrift.ByteType,
      "a column index boolean list has an unexpected element type",
    )
    (0 until size).map { _ => reader.unsignedByte() != 0 }.toVector

  private def readBinaryList(reader: ThriftReader): Vector[Array[Byte]] =
    val (size, kind) = listHeader(reader)
    require(kind == Thrift.Binary, "a column index binary list has an unexpected element type")
    (0 until size).map { _ => reader.binary() }.toVector

  private def readLongList(reader: ThriftReader): Vector[Long] =
    val (size, kind) = listHeader(reader)
    require(
      kind == Thrift.I64 || kind == Thrift.I32,
      "a column index long list has an unexpected element type",
    )
    (0 until size).map { _ => reader.zigZagLong() }.toVector

  private def readPageLocations(reader: ThriftReader): Vector[ParquetMeta.PageLocation] =
    ParquetMeta.structList(reader, "an offset index is not a list of page locations")(
      parsePageLocation,
    )

  private def parsePageLocation(reader: ThriftReader): ParquetMeta.PageLocation =
    var offset = 0L
    var compressed = 0
    var firstRow = 0L
    reader.eachField { header =>
      reader.fieldId(header) match
        case 1 => offset = reader.zigZagLong()
        case 2 => compressed = reader.zigZagInt()
        case 3 => firstRow = reader.zigZagLong()
        case _ => reader.skip(header & 0x0f)
    }
    ParquetMeta.PageLocation(offset, compressed, firstRow)
end ParquetPageIndex
