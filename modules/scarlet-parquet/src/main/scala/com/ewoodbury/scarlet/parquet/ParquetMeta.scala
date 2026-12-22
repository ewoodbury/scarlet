package com.ewoodbury.scarlet.parquet

import java.io.{ByteArrayOutputStream, RandomAccessFile}

/**
 * The Parquet metadata this module decodes: the footer's file metadata (schema leaves, row groups,
 * column chunks, statistics) and one page header. Compact-protocol field ids follow the format's
 * thrift definition; unknown fields are skipped by type, so newer writers still read. Every thrift
 * integer is a zigzag varint; nested structs restore the caller's field-id delta state when they
 * end, so a struct's fields keep their ids.
 *
 * The parse loops accumulate one struct's fields into `var`s: the compact protocol allows only a
 * single forward pass per struct, so there is no other way to collect a field's value where its
 * header sits. The suppression is scoped to this parser object.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[parquet] object ParquetMeta:

  final case class ChunkStatistics(
      nullCount: Option[Long],
      minBytes: Option[Array[Byte]],
      maxBytes: Option[Array[Byte]],
      minIsValue: Boolean = true,
      maxIsValue: Boolean = true,
      minExact: Boolean = true,
      maxExact: Boolean = true,
  )

  /** Where the column and offset indexes sit. They are outside the column chunk's data bytes. */
  final case class PageIndexLocation(
      columnOffset: Long,
      columnLength: Int,
      offsetOffset: Long,
      offsetLength: Int,
  )

  final case class PageLocation(offset: Long, compressedSize: Int, firstRow: Long)

  final case class PageStats(
      nullPage: Boolean,
      min: Array[Byte],
      max: Array[Byte],
      nullCount: Option[Long],
  )

  final case class ColumnChunkMeta(
      physical: Int,
      codec: Int,
      numValues: Long,
      totalUncompressedSize: Long,
      totalCompressedSize: Long,
      dataPageOffset: Long,
      dictionaryPageOffset: Option[Long],
      statistics: Option[ChunkStatistics],
      pageIndex: Option[PageIndexLocation] = None,
  )

  final case class RowGroupMeta(
      numRows: Long,
      chunks: Vector[ColumnChunkMeta],
  )

  /**
   * `columnOrders` is one flag per leaf: true when that leaf's order is the type-defined order. An
   * empty vector means the file did not say, so byte-array order is unknown.
   */
  final case class FileMeta(
      numRows: Long,
      leaves: Vector[LeafSchema],
      rowGroups: Vector[RowGroupMeta],
      columnOrders: Vector[Boolean] = Vector.empty,
  )

  /**
   * One page header, with the serialized header length so the caller can read exactly the page
   * bytes that follow.
   */
  final case class PageHeaderInfo(
      pageType: Int,
      compressedSize: Int,
      uncompressedSize: Int,
      numValues: Int,
      encoding: Int,
      headerBytes: Int,
  )

  private val Magic = Array[Byte]('P', 'A', 'R', '1')

  /**
   * Reads the footer at the end of `file` and decodes the metadata. The file is `PAR1`, the row
   * groups, the serialized footer, the footer's little-endian length, and `PAR1`; the footer
   * itself is a bare FileMetaData struct with no magic of its own.
   */
  def readFooter(file: RandomAccessFile): FileMeta =
    val length = file.length()
    if length < 12 then throw new IllegalArgumentException("the file is too short to be Parquet")
    file.seek(length - 8)
    val tail = readFully(file, 8)
    requireMagic(tail.takeRight(4), "the file does not end with the Parquet magic")
    val footerLength = littleEndianInt(tail, 0)
    if footerLength <= 0 || footerLength > length - 12 then
      throw new IllegalArgumentException(s"the Parquet footer length $footerLength is implausible")
    file.seek(0)
    requireMagic(readFully(file, 4), "the file does not start with the Parquet magic")
    file.seek(length - 8 - footerLength)
    parse(readFully(file, footerLength))

  private def readFully(file: RandomAccessFile, count: Int): Array[Byte] =
    val bytes = new Array[Byte](count)
    val read = file.read(bytes)
    if read != count then throw new IllegalArgumentException("the Parquet file ends unexpectedly")
    bytes

  private def requireMagic(bytes: Array[Byte], reason: String): Unit =
    if !bytes.sameElements(Magic) then throw new IllegalArgumentException(reason)

  private def littleEndianInt(bytes: Array[Byte], from: Int): Int =
    (bytes(from) & 0xff) |
      ((bytes(from + 1) & 0xff) << 8) |
      ((bytes(from + 2) & 0xff) << 16) |
      ((bytes(from + 3) & 0xff) << 24)

  /** Parses one FileMetaData struct from its compact-protocol bytes. */
  def parse(bytes: Array[Byte]): FileMeta =
    val reader = ThriftReader(bytes)
    var numRows = 0L
    var leaves = Vector.empty[LeafSchema]
    var groups = Vector.empty[RowGroupMeta]
    var orders = Vector.empty[Boolean]
    reader.beginStruct()
    var done = false
    while !done do
      val header = reader.fieldHeader()
      if header == 0 then done = true
      else
        reader.fieldId(header) match
          case 1 => reader.skip(Thrift.I32) // version
          case 2 => leaves = leavesOf(nested(reader)(parseSchemaElements))
          case 3 => numRows = reader.zigZagLong()
          case 4 => groups = nested(reader)(parseRowGroups)
          case 7 => orders = nested(reader)(parseColumnOrders)
          case _ => reader.skip(header & 0x0f)
    FileMeta(numRows, leaves, groups, alignOrders(orders, leaves.length))

  /** Runs `body` as a nested struct, restoring this struct's delta state afterwards. */
  private def nested[A](reader: ThriftReader)(body: ThriftReader => A): A =
    val saved = reader.lastFieldId
    reader.beginStruct()
    val result = body(reader)
    reader.restoreFieldId(saved)
    result

  /** One schema element, kept raw; `leavesOf` filters and maps the leaves. */
  private final case class SchemaEle(
      name: String,
      physical: Int,
      typeLength: Option[Int],
      repetition: Option[Int],
      numChildren: Int,
      converted: Option[Int],
      scale: Option[Int],
      precision: Option[Int],
      logical: Option[Int],
      timestampUnit: Option[Int],
  )

  /** The flattened schema's leaves in order; a nested group is a refusal, flat or nothing. */
  private def leavesOf(elements: Vector[SchemaEle]): Vector[LeafSchema] =
    elements.zipWithIndex.foreach { (element, index) =>
      if index > 0 && element.numChildren > 0 then
        throw new IllegalArgumentException(
          s"nested schema group '${element.name}' is not supported; this reader reads flat schemas",
        )
    }
    elements.filter(_.physical >= 0).map { element =>
      LeafSchema(
        element.name,
        element.physical,
        element.repetition.contains(ParquetFormat.RepetitionOptional),
        element.typeLength,
        element.converted,
        element.logical,
        element.precision,
        element.scale,
        element.timestampUnit,
      )
    }

  private def parseSchemaElements(reader: ThriftReader): Vector[SchemaEle] =
    val (size, kind) = ParquetMeta.listHeader(reader)
    require(kind == Thrift.StructType, "the Parquet schema is not a list of structs")
    (0 until size).map { _ => nested(reader)(parseSchemaElement) }.toVector

  private def parseSchemaElement(reader: ThriftReader): SchemaEle =
    var physical = -1
    var typeLength = Option.empty[Int]
    var repetition = Option.empty[Int]
    var name = ""
    var numChildren = 0
    var converted = Option.empty[Int]
    var scale = Option.empty[Int]
    var precision = Option.empty[Int]
    var logical = Option.empty[Int]
    var timestampUnit = Option.empty[Int]
    reader.beginStruct()
    var done = false
    while !done do
      val header = reader.fieldHeader()
      if header == 0 then done = true
      else
        reader.fieldId(header) match
          case 1 => physical = reader.zigZagInt()
          case 2 => typeLength = Some(reader.zigZagInt())
          case 3 => repetition = Some(reader.zigZagInt())
          case 4 => name = reader.text()
          case 5 => numChildren = reader.zigZagInt()
          case 6 => converted = Some(reader.zigZagInt())
          case 7 => scale = Some(reader.zigZagInt())
          case 8 => precision = Some(reader.zigZagInt())
          case 10 =>
            val (member, unit) = parseLogicalType(reader)
            logical = Some(member)
            timestampUnit = unit
          case _ => reader.skip(header & 0x0f)
    SchemaEle(
      name,
      physical,
      typeLength,
      repetition,
      numChildren,
      converted,
      scale,
      precision,
      logical,
      timestampUnit,
    )

  /**
   * The LogicalType union's member id, and the TIMESTAMP member's unit when the union's bytes
   * carry it readably. A compact writer encodes the union as a struct whose one field is the
   * member: the member id sits in the field header's high nibble (every struct starts its deltas
   * at zero), the member's value struct follows and ends at its own stop, and the union
   * pseudo-struct ends at one more stop. The TIMESTAMP member's value struct carries the unit as
   * its field 1, so a compact TIMESTAMP union keeps it — but only when that field arrives as an
   * integer; DuckDB writes the member's first field under a boolean header, which carries no unit,
   * so any other kind skips the field and leaves the unit as none. A writer that keeps the
   * parent's delta state instead encodes the member as a long-form field header starting with a
   * struct kind; the byte after the field header tells them apart. That form gives the member id
   * only, so its unit reads as none and a TIMESTAMP leaf there is refused by name.
   */
  private def parseLogicalType(reader: ThriftReader): (Int, Option[Int]) =
    val header = reader.fieldHeader()
    val kind = header & 0x0f
    if kind != Thrift.StructType then
      reader.skip(kind)
      (-1, None)
    else if reader.peekKind() == Thrift.StructType then
      val saved = reader.lastFieldId
      reader.beginStruct()
      var member = -1
      var done = false
      while !done do
        val b = reader.fieldHeader()
        if b == 0 then done = true
        else
          val id = reader.fieldId(b)
          if member < 0 then member = id
          reader.skip(b & 0x0f)
      reader.restoreFieldId(saved)
      (member, None)
    else
      val member = (header >>> 4) & 0x0f
      val saved = reader.lastFieldId
      reader.beginStruct()
      var unit = Option.empty[Int]
      var done = false
      while !done do
        val b = reader.fieldHeader()
        if b == 0 then done = true
        else
          val kind = b & 0x0f
          val id = reader.fieldId(b)
          val integer = kind == Thrift.I16 || kind == Thrift.I32 || kind == Thrift.I64
          if member == ParquetFormat.LogicalTimestamp && id == 1 && integer then
            unit = Some(reader.zigZagInt())
          else reader.skip(kind)
      reader.restoreFieldId(saved)
      // The member's value struct ended at the stop above; the union struct ends at the next one.
      val _ = reader.fieldHeader()
      (member, unit)

  private def parseRowGroups(reader: ThriftReader): Vector[RowGroupMeta] =
    val (size, kind) = ParquetMeta.listHeader(reader)
    require(kind == Thrift.StructType, "the Parquet row groups are not a list of structs")
    (0 until size).map { _ => nested(reader)(parseRowGroup) }.toVector

  private def parseRowGroup(reader: ThriftReader): RowGroupMeta =
    var numRows = 0L
    var chunks = Vector.empty[ColumnChunkMeta]
    reader.beginStruct()
    var done = false
    while !done do
      val header = reader.fieldHeader()
      if header == 0 then done = true
      else
        reader.fieldId(header) match
          case 1 => chunks = nested(reader)(parseColumnChunks)
          case 2 => val _ = reader.zigZagInt() // total_byte_size
          case 3 => numRows = reader.zigZagLong()
          case _ => reader.skip(header & 0x0f)
    RowGroupMeta(numRows, chunks)

  private def parseColumnChunks(reader: ThriftReader): Vector[ColumnChunkMeta] =
    val (size, kind) = ParquetMeta.listHeader(reader)
    require(kind == Thrift.StructType, "the Parquet column chunks are not a list of structs")
    (0 until size).map { _ => nested(reader)(parseColumnChunk) }.toVector

  private def parseColumnChunk(reader: ThriftReader): ColumnChunkMeta =
    var meta = ColumnChunkMeta(-1, ParquetFormat.Uncompressed, 0L, 0L, 0L, 0L, None, None)
    var columnOffset = Option.empty[Long]
    var columnLength = Option.empty[Int]
    var offsetOffset = Option.empty[Long]
    var offsetLength = Option.empty[Int]
    reader.beginStruct()
    var done = false
    while !done do
      val header = reader.fieldHeader()
      if header == 0 then done = true
      else
        reader.fieldId(header) match
          case 2 => val _ = reader.zigZagLong() // file_offset, deprecated
          case 3 => meta = nested(reader)(parseColumnMetaData)
          case 4 => offsetOffset = Some(reader.zigZagLong())
          case 5 => offsetLength = Some(reader.zigZagInt())
          case 6 => columnOffset = Some(reader.zigZagLong())
          case 7 => columnLength = Some(reader.zigZagInt())
          case _ => reader.skip(header & 0x0f)
    val pageIndex =
      for
        columnsAt <- columnOffset
        columnsBytes <- columnLength
        offsetsAt <- offsetOffset
        offsetsBytes <- offsetLength
      yield PageIndexLocation(columnsAt, columnsBytes, offsetsAt, offsetsBytes)
    meta.copy(pageIndex = pageIndex)

  private def parseColumnMetaData(reader: ThriftReader): ColumnChunkMeta =
    var physical = -1
    var codec = ParquetFormat.Uncompressed
    var numValues = 0L
    var totalUncompressedSize = 0L
    var totalCompressedSize = 0L
    var dataPageOffset = 0L
    var dictionaryPageOffset = Option.empty[Long]
    var statistics = Option.empty[ChunkStatistics]
    reader.beginStruct()
    var done = false
    while !done do
      val header = reader.fieldHeader()
      if header == 0 then done = true
      else
        reader.fieldId(header) match
          case 1 => physical = reader.zigZagInt()
          case 2 => skipWholeList(reader)
          case 3 => skipWholeList(reader)
          case 4 => codec = reader.zigZagInt()
          case 5 => numValues = reader.zigZagLong()
          case 6 => totalUncompressedSize = reader.zigZagLong()
          case 7 => totalCompressedSize = reader.zigZagLong()
          case 9 => dataPageOffset = reader.zigZagLong()
          case 11 => dictionaryPageOffset = Some(reader.zigZagLong())
          case 12 => statistics = Some(nested(reader)(parseStatistics))
          case _ => reader.skip(header & 0x0f)
    ColumnChunkMeta(
      physical,
      codec,
      numValues,
      totalUncompressedSize,
      totalCompressedSize,
      dataPageOffset,
      dictionaryPageOffset,
      statistics,
    )

  private def parseStatistics(reader: ThriftReader): ChunkStatistics =
    var nullCount = Option.empty[Long]
    var deprecatedMax = Option.empty[Array[Byte]]
    var deprecatedMin = Option.empty[Array[Byte]]
    var valueMax = Option.empty[Array[Byte]]
    var valueMin = Option.empty[Array[Byte]]
    var minExact = true
    var maxExact = true
    reader.beginStruct()
    var done = false
    while !done do
      val header = reader.fieldHeader()
      if header == 0 then done = true
      else
        reader.fieldId(header) match
          case 1 => deprecatedMax = Some(reader.binary())
          case 2 => deprecatedMin = Some(reader.binary())
          case 3 => nullCount = Some(reader.zigZagLong())
          case 5 => valueMax = Some(reader.binary())
          case 6 => valueMin = Some(reader.binary())
          case 7 => maxExact = exactFlag(header, reader)
          case 8 => minExact = exactFlag(header, reader)
          case _ => reader.skip(header & 0x0f)
    // min_value / max_value win. Deprecated min / max are kept only as a fallback, and they are
    // not type-ordered unless the file says the column order is the type order.
    ChunkStatistics(
      nullCount,
      valueMin.orElse(deprecatedMin),
      valueMax.orElse(deprecatedMax),
      minIsValue = valueMin.isDefined,
      maxIsValue = valueMax.isDefined,
      minExact = minExact,
      maxExact = maxExact,
    )

  /** Absent exactness is exact. A non-boolean form is skipped and treated as exact. */
  private def exactFlag(header: Int, reader: ThriftReader): Boolean =
    (header & 0x0f) match
      case Thrift.BooleanTrue => true
      case Thrift.BooleanFalse => false
      case other =>
        reader.skip(other)
        true

  /**
   * Column orders align with leaves. A leading root element (one longer than the leaf list) is
   * dropped. Any other length means the file did not say, so byte-array order stays unknown.
   */
  private def alignOrders(orders: Vector[Boolean], leaves: Int): Vector[Boolean] =
    if orders.length == leaves then orders
    else if orders.length == leaves + 1 then orders.drop(1)
    else Vector.empty

  private def parseColumnOrders(reader: ThriftReader): Vector[Boolean] =
    val (size, kind) = ParquetMeta.listHeader(reader)
    require(kind == Thrift.StructType, "Parquet column orders are not a list of structs")
    (0 until size).map { _ => nested(reader)(parseColumnOrder) }.toVector

  /** True when the column order is the empty TYPE_ORDER member. Anything else is undefined. */
  private def parseColumnOrder(reader: ThriftReader): Boolean =
    var defined = false
    reader.beginStruct()
    var done = false
    while !done do
      val header = reader.fieldHeader()
      if header == 0 then done = true
      else
        reader.fieldId(header) match
          case 1 =>
            defined = true
            reader.skip(header & 0x0f)
          case _ => reader.skip(header & 0x0f)
    defined

  private def skipWholeList(reader: ThriftReader): Unit =
    val (size, kind) = ParquetMeta.listHeader(reader)
    (0 until size).foreach { _ => reader.skipElement(kind) }

  /** A compact list header: the size nibble (or a raw varint past 14) and the element kind. */
  def listHeader(reader: ThriftReader): (Int, Int) =
    val b = reader.fieldHeader()
    require(b != 0, "a Parquet metadata list header is missing")
    var size = (b >>> 4) & 0x0f
    if size == 15 then size = reader.varInt().toInt
    (size, b & 0x0f)

  /** Parses one page header at the reader's position; the caller reads a fresh reader per page. */
  def parsePageHeader(reader: ThriftReader): PageHeaderInfo =
    var pageType = -1
    var compressedSize = 0
    var uncompressedSize = 0
    var numValues = 0
    var encoding = ParquetFormat.Plain
    reader.beginStruct()
    var done = false
    while !done do
      val header = reader.fieldHeader()
      if header == 0 then done = true
      else
        reader.fieldId(header) match
          case 1 => pageType = reader.zigZagInt()
          case 2 => uncompressedSize = reader.zigZagInt()
          case 3 => compressedSize = reader.zigZagInt()
          case 5 =>
            val (values, enc) = nested(reader)(parseDataPageHeaderFields)
            numValues = values
            encoding = enc
          case 7 =>
            // DictionaryPageHeader: num_values; the dictionary itself is PLAIN.
            numValues = nested(reader)(parseDataPageHeaderFields)._1
          case other => reader.skip(other & 0x0f)
    PageHeaderInfo(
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
    reader.beginStruct()
    var done = false
    while !done do
      val header = reader.fieldHeader()
      if header == 0 then done = true
      else
        reader.fieldId(header) match
          case 1 => numValues = reader.zigZagInt()
          case 2 => encoding = reader.zigZagInt()
          case other => reader.skip(other & 0x0f)
    (numValues, encoding)

  /** The integer statistics bound, or none when the bytes are not that physical type. */
  def statLong(physical: Int, bytes: Array[Byte]): Option[Long] = physical match
    case ParquetFormat.TypeInt32 =>
      if bytes.length < 4 then None
      else
        Some(
          ((bytes(0) & 0xff) | ((bytes(1) & 0xff) << 8) | ((bytes(2) & 0xff) << 16) |
            ((bytes(3) & 0xff) << 24)).toLong,
        )
    case ParquetFormat.TypeInt64 =>
      if bytes.isEmpty then None
      else
        Some(bytes.take(8).zipWithIndex.foldLeft(0L) { (acc, pair) =>
          acc | ((pair._1 & 0xff).toLong << (8 * pair._2))
        })
    case ParquetFormat.TypeFixed =>
      if bytes.isEmpty || bytes.length > 8 then None
      else Some(PlainCodecs.readFixedLong(Cursor(bytes, 0), bytes.length))
    case _ => None

  /**
   * ColumnIndex bytes. Boundary order is UNORDERED; null counts are written when every page has
   * one.
   */
  def columnIndexBytes(pages: Vector[PageStats]): Array[Byte] =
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
  def offsetIndexBytes(pages: Vector[PageLocation]): Array[Byte] =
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

  def parseColumnIndex(bytes: Array[Byte]): Vector[PageStats] =
    val reader = ThriftReader(bytes)
    var nullPages = Vector.empty[Boolean]
    var mins = Vector.empty[Array[Byte]]
    var maxs = Vector.empty[Array[Byte]]
    var nullCounts = Option.empty[Vector[Long]]
    reader.beginStruct()
    var done = false
    while !done do
      val header = reader.fieldHeader()
      if header == 0 then done = true
      else
        reader.fieldId(header) match
          case 1 => nullPages = readBoolList(reader)
          case 2 => mins = readBinaryList(reader)
          case 3 => maxs = readBinaryList(reader)
          case 4 => val _ = reader.zigZagInt()
          case 5 => nullCounts = Some(readLongList(reader))
          case _ => reader.skip(header & 0x0f)
    if mins.length != nullPages.length || maxs.length != nullPages.length then
      throw new IllegalArgumentException("the column index pages disagree on their length")
    nullCounts.foreach { counts =>
      if counts.length != nullPages.length then
        throw new IllegalArgumentException("the column index null counts disagree on their length")
    }
    nullPages.zip(mins.zip(maxs)).zipWithIndex.map { case ((nullPage, (min, max)), index) =>
      PageStats(nullPage, min, max, nullCounts.flatMap(_.lift(index)))
    }

  def parseOffsetIndex(bytes: Array[Byte]): Vector[PageLocation] =
    val reader = ThriftReader(bytes)
    var pages = Vector.empty[PageLocation]
    reader.beginStruct()
    var done = false
    while !done do
      val header = reader.fieldHeader()
      if header == 0 then done = true
      else
        reader.fieldId(header) match
          case 1 => pages = readPageLocations(reader)
          case _ => reader.skip(header & 0x0f)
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

  private def readPageLocations(reader: ThriftReader): Vector[PageLocation] =
    val (size, kind) = listHeader(reader)
    require(kind == Thrift.StructType, "an offset index is not a list of page locations")
    (0 until size).map { _ => nested(reader)(parsePageLocation) }.toVector

  private def parsePageLocation(reader: ThriftReader): PageLocation =
    var offset = 0L
    var compressed = 0
    var firstRow = 0L
    reader.beginStruct()
    var done = false
    while !done do
      val header = reader.fieldHeader()
      if header == 0 then done = true
      else
        reader.fieldId(header) match
          case 1 => offset = reader.zigZagLong()
          case 2 => compressed = reader.zigZagInt()
          case 3 => firstRow = reader.zigZagLong()
          case _ => reader.skip(header & 0x0f)
    PageLocation(offset, compressed, firstRow)
end ParquetMeta
