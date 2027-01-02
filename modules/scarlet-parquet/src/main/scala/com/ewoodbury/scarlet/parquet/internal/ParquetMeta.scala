package com.ewoodbury.scarlet.parquet.internal

import java.io.{ByteArrayOutputStream, RandomAccessFile}

import com.ewoodbury.scarlet.core.internal.ScarletFailure

/**
 * The Parquet metadata this module decodes: the footer's file metadata (schema leaves, row groups,
 * column chunks, statistics) and one page header. Compact-protocol field ids follow the format's
 * thrift definition; unknown fields are skipped by type, so newer writers still read. Every thrift
 * integer is a zigzag varint; nested structs restore the caller's field-id delta state when they
 * end, so a struct's fields keep their ids.
 *
 * Each struct is one forward pass (`ThriftReader.eachField`). The compact protocol gives a field's
 * value only where its header sits, so the parser accumulates that struct's fields into `var`s.
 * The suppression is scoped to this parser object.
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
      /** The chunk of each leaf of a nested column. */
      parts: Vector[ColumnChunkMeta] = Vector.empty,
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
      /** Data-page-v2 counts and level lengths; the defaults are the v1 shape. */
      numNulls: Int = -1,
      numRows: Int = -1,
      definitionLevelByteLength: Int = 0,
      repetitionLevelByteLength: Int = 0,
      isCompressed: Boolean = true,
      /** The page header's CRC over the decompressed page, when the writer recorded one. */
      crc: Option[Int] = None,
  )

  private val Magic = Array[Byte]('P', 'A', 'R', '1')

  /**
   * Reads the footer at the end of `file` and decodes the metadata. The file is `PAR1`, the row
   * groups, the serialized footer, the footer's little-endian length, and `PAR1`; the footer
   * itself is a bare FileMetaData struct with no magic of its own. One read of the end of the file
   * brings all of a small footer, and all of a small file.
   */
  def readFooter(file: RandomAccessFile): FileMeta =
    val length = file.length()
    if length < 12 then throw ScarletFailure.user("the file is too short to be Parquet")
    val end = math.min(length, EndBytes.toLong).toInt
    file.seek(length - end)
    val tail = readFully(file, end)
    requireMagic(tail.takeRight(4), "the file does not end with the Parquet magic")
    val footerLength = Cursor(tail, end - 8).littleEndian(4).toInt
    if footerLength <= 0 || footerLength > length - 12 then
      throw ScarletFailure.user(s"the Parquet footer length $footerLength is implausible")
    val head =
      if end == length then tail.take(4)
      else
        file.seek(0)
        readFully(file, 4)
    requireMagic(head, "the file does not start with the Parquet magic")
    val from = end - 8 - footerLength
    val footer =
      if from >= 0 then java.util.Arrays.copyOfRange(tail, from, end - 8)
      else
        file.seek(length - 8 - footerLength)
        readFully(file, footerLength)
    DamagedFile.guard("the Parquet footer")(FooterCache.parsed(footer)(parse))

  /** How much [[readFooter]] first reads of the end of a file. */
  private val EndBytes = 8192

  private def readFully(file: RandomAccessFile, count: Int): Array[Byte] =
    val bytes = new Array[Byte](count)
    val read = file.read(bytes)
    if read != count then throw ScarletFailure.user("the Parquet file ends unexpectedly")
    bytes

  private def requireMagic(bytes: Array[Byte], reason: String): Unit =
    if !bytes.sameElements(Magic) then throw ScarletFailure.user(reason)

  /** Parses one FileMetaData struct from its compact-protocol bytes. */
  def parse(bytes: Array[Byte]): FileMeta =
    val reader = ThriftReader(bytes)
    var numRows = 0L
    var sawSchema = false
    var sawNumRows = false
    var sawGroups = false
    var columns = Vector.empty[TopColumn]
    var groups = Vector.empty[RowGroupMeta]
    var orders = Vector.empty[Boolean]
    reader.eachField { header =>
      reader.fieldId(header) match
        case 1 => reader.skip(Thrift.I32) // version
        case 2 =>
          sawSchema = true
          columns = columnsOf(nested(reader)(parseSchemaElements))
        case 3 =>
          sawNumRows = true
          numRows = reader.zigZagLong()
        case 4 =>
          sawGroups = true
          groups = nested(reader)(parseRowGroups)
        case 7 => orders = nested(reader)(parseColumnOrders)
        case _ => reader.skip(header & 0x0f)
    }
    // A damaged footer can stop early and look like an empty file; a real footer is one
    // struct that consumes its bytes and says what it holds.
    if reader.position != bytes.length then
      throw ScarletFailure.user("the Parquet footer does not parse to the end of its bytes")
    if !sawSchema || columns.isEmpty then
      throw ScarletFailure.user("the Parquet footer has no schema")
    if !sawNumRows then throw ScarletFailure.user("the Parquet footer has no row count")
    // A zero-row file may omit the row_groups field entirely; a file with rows must not.
    if !sawGroups && numRows > 0 then
      throw ScarletFailure.user("the Parquet footer has no row groups")
    if numRows < 0 || groups.exists(_.numRows < 0) then
      throw ScarletFailure.user("the Parquet footer has a negative row count")
    if groups.map(_.numRows).sum != numRows then
      throw ScarletFailure.user(
        s"the Parquet footer says $numRows rows but its row groups hold ${groups.map(_.numRows).sum}",
      )
    val leaves = columns.map(_.leaf)
    val known = alignOrders(orders, columns.map(_.chunks).sum)
    val asStored = columns.forall { column =>
      column.leaf.physical >= 0 && column.leaf.stored == StoredForm.AsIs
    }
    if asStored then FileMeta(numRows, leaves, groups, known)
    else
      FileMeta(
        numRows,
        leaves,
        groups.map(aligned(_, columns)),
        if known.isEmpty then known
        else columns.map(column => known.lift(column.from).contains(true)),
      )

  /** Runs `body` as a nested struct, restoring this struct's delta state afterwards. */
  private inline def nested[A](reader: ThriftReader)(inline body: ThriftReader => A): A =
    val saved = reader.lastFieldId
    reader.beginStruct()
    val result = body(reader)
    reader.restoreFieldId(saved)
    result

  /** One schema element, kept raw. */
  private[internal] final case class SchemaEle(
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
      unsignedBits: Option[Int],
  )

  /** One column of the table: what it is, and which of the file's chunks belong to it. */
  private final case class TopColumn(leaf: LeafSchema, from: Int, chunks: Int)

  /**
   * The columns below the root, in order. A group is one column, and the chunks of all its leaves
   * belong to it.
   */
  @SuppressWarnings(Array("org.wartremover.warts.SeqApply"))
  private def columnsOf(elements: Vector[SchemaEle]): Vector[TopColumn] =
    var out = Vector.empty[TopColumn]
    var at = if elements.headOption.exists(_.physical < 0) then 1 else 0
    var chunk = 0
    while at < elements.length do
      val (top, from) = (elements(at), at)
      var open = 1L
      var chunks = 0
      while open > 0L do
        if at >= elements.length then
          throw ScarletFailure.user(s"the Parquet schema ends inside the group '${top.name}'")
        val element = elements(at)
        if element.numChildren > 0 then open += element.numChildren.toLong
        else if element.physical >= 0 then chunks += 1
        open -= 1L
        at += 1
      out = out :+ TopColumn(topOf(elements.slice(from, at)), chunk, chunks)
      chunk += chunks
    out

  /** A column of the table. A struct, list or map has all its elements in `inside`. */
  private def topOf(inside: Vector[SchemaEle]): LeafSchema =
    inside match
      case element +: rest
          if rest.nonEmpty || element.physical < 0 ||
            element.repetition.contains(ParquetFormat.RepetitionRepeated) =>
        val shape = NestedShape.of(inside)
        LeafSchema(
          element.name,
          -1,
          !element.repetition.contains(ParquetFormat.RepetitionRequired),
          None,
          None,
          None,
          None,
          None,
          None,
          shape.left.toOption,
          shape = shape.toOption,
        )
      case _ => leafOf(inside.headOption.getOrElse(throw new IllegalStateException("no column")))

  private[internal] def leafOf(element: SchemaEle): LeafSchema =
    val stored = storedOf(element)
    val plain = LeafSchema(
      element.name,
      element.physical,
      !element.repetition.contains(ParquetFormat.RepetitionRequired),
      element.typeLength,
      element.converted,
      element.logical,
      element.precision,
      element.scale,
      element.timestampUnit,
    )
    stored match
      case StoredForm.Int96 | StoredForm.Nanos =>
        plain.copy(
          physical = ParquetFormat.TypeInt64,
          converted = Some(ParquetFormat.ConvertedTimestampMicros),
          logical = None,
          stored = stored,
        )
      case StoredForm.Unsigned32 | StoredForm.Unsigned64 =>
        plain.copy(
          physical = ParquetFormat.TypeInt64,
          converted = None,
          logical = None,
          stored = stored,
        )
      case StoredForm.AsIs if unsignedBits(element).isDefined =>
        // The values of 8 and 16 bits are the same as signed numbers of 32.
        plain.copy(converted = None, logical = None)
      case StoredForm.AsIs => plain

  /** The width of an unsigned integer, from either of its annotations. */
  private def unsignedBits(element: SchemaEle): Option[Int] = element.converted match
    case Some(11) => Some(8)
    case Some(12) => Some(16)
    case Some(13) => Some(32)
    case Some(14) => Some(64)
    case _ => element.unsignedBits

  private def storedOf(element: SchemaEle): StoredForm =
    element.physical match
      case ParquetFormat.TypeInt96 => StoredForm.Int96
      case ParquetFormat.TypeInt64
          if element.logical.contains(ParquetFormat.LogicalTimestamp) &&
            element.timestampUnit.contains(ParquetFormat.UnitNanos) =>
        StoredForm.Nanos
      case ParquetFormat.TypeInt64 if unsignedBits(element).isDefined => StoredForm.Unsigned64
      case ParquetFormat.TypeInt32 if unsignedBits(element).contains(32) => StoredForm.Unsigned32
      case _ => StoredForm.AsIs

  /**
   * The chunks of a nested column. Sizes are of all of them. No scan reads the pages of this as
   * those of a flat column.
   */
  private def nestedChunk(parts: Vector[ColumnChunkMeta]): ColumnChunkMeta =
    ColumnChunkMeta(
      -1,
      ParquetFormat.Uncompressed,
      parts.iterator.map(_.numValues).foldLeft(0L)(math.max),
      parts.iterator.map(_.totalUncompressedSize).sum,
      parts.iterator.map(_.totalCompressedSize).sum,
      0L,
      None,
      None,
      parts = parts,
    )

  /** One chunk for each column, so a column's place is also the place of its chunk. */
  private def aligned(group: RowGroupMeta, columns: Vector[TopColumn]): RowGroupMeta =
    group.copy(chunks = columns.flatMap { column =>
      if column.leaf.physical < 0 then
        List(nestedChunk(group.chunks.slice(column.from, column.from + column.chunks)))
      else
        val chunk = group.chunks.lift(column.from)
        // The bounds are in the stored form. Without them, no filter and no `min` uses them.
        (if column.leaf.stored == StoredForm.AsIs then chunk
         else
           chunk.map { found =>
             found.copy(
               statistics = found.statistics.map(_.copy(minBytes = None, maxBytes = None)),
               pageIndex = None,
             )
           }
        ).toList
    })

  private def parseSchemaElements(reader: ThriftReader): Vector[SchemaEle] =
    structList(reader, "the Parquet schema is not a list of structs")(parseSchemaElement)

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
    var unsignedBits = Option.empty[Int]
    reader.eachField { header =>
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
          val found = parseLogicalType(reader)
          logical = Some(found.member)
          timestampUnit = found.unit
          unsignedBits = found.unsignedBits
        case _ => reader.skip(header & 0x0f)
    }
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
      unsignedBits,
    )

  /** The member of a LogicalType, a TIMESTAMP's unit, and the width of an unsigned INTEGER. */
  private final case class LogicalMember(
      member: Int,
      unit: Option[Int] = None,
      unsignedBits: Option[Int] = None,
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
  private def parseLogicalType(reader: ThriftReader): LogicalMember =
    val header = reader.fieldHeader()
    val kind = header & 0x0f
    if kind != Thrift.StructType then
      reader.skip(kind)
      LogicalMember(-1)
    else if reader.peekKind() == Thrift.StructType then
      val saved = reader.lastFieldId
      var member = -1
      reader.eachField { b =>
        val id = reader.fieldId(b)
        if member < 0 then member = id
        reader.skip(b & 0x0f)
      }
      reader.restoreFieldId(saved)
      LogicalMember(member)
    else
      val member = (header >>> 4) & 0x0f
      val saved = reader.lastFieldId
      var unit = Option.empty[Int]
      var bits = Option.empty[Int]
      var signed = true
      reader.eachField { b =>
        val kind = b & 0x0f
        val id = reader.fieldId(b)
        val integer = kind == Thrift.I16 || kind == Thrift.I32 || kind == Thrift.I64
        if (member == ParquetFormat.LogicalTimestamp || member == ParquetFormat.LogicalTime) &&
          id == 1 && integer
        then unit = Some(reader.zigZagInt())
        else if (member == ParquetFormat.LogicalTimestamp ||
            member == ParquetFormat.LogicalTime) && id == 2 && kind == Thrift.StructType
        then unit = parseTimeUnit(reader)
        else if member == ParquetFormat.LogicalInteger && id == 1 && kind == Thrift.ByteType then
          bits = Some(reader.unsignedByte())
        else if member == ParquetFormat.LogicalInteger && id == 2 && kind == Thrift.BooleanFalse
        then signed = false
        else reader.skip(kind)
      }
      reader.restoreFieldId(saved)
      // The member's value struct ended at the stop above; the union struct ends at the next one.
      val _ = reader.fieldHeader()
      LogicalMember(member, unit, if signed then None else bits)

  /** The TimeUnit union: its one member is an empty struct, and the member's id is the unit. */
  private def parseTimeUnit(reader: ThriftReader): Option[Int] =
    var unit = Option.empty[Int]
    nested(reader) { inner =>
      inner.eachField { header =>
        val id = inner.fieldId(header)
        if unit.isEmpty then unit = Some(id - 1)
        inner.skip(header & 0x0f)
      }
    }
    unit

  private def parseRowGroups(reader: ThriftReader): Vector[RowGroupMeta] =
    structList(reader, "the Parquet row groups are not a list of structs")(parseRowGroup)

  private def parseRowGroup(reader: ThriftReader): RowGroupMeta =
    var numRows = 0L
    var chunks = Vector.empty[ColumnChunkMeta]
    reader.eachField { header =>
      reader.fieldId(header) match
        case 1 => chunks = nested(reader)(parseColumnChunks)
        case 2 => val _ = reader.zigZagInt() // total_byte_size
        case 3 => numRows = reader.zigZagLong()
        case _ => reader.skip(header & 0x0f)
    }
    RowGroupMeta(numRows, chunks)

  private def parseColumnChunks(reader: ThriftReader): Vector[ColumnChunkMeta] =
    structList(reader, "the Parquet column chunks are not a list of structs")(parseColumnChunk)

  private def parseColumnChunk(reader: ThriftReader): ColumnChunkMeta =
    var meta = ColumnChunkMeta(-1, ParquetFormat.Uncompressed, 0L, 0L, 0L, 0L, None, None)
    var columnOffset = Option.empty[Long]
    var columnLength = Option.empty[Int]
    var offsetOffset = Option.empty[Long]
    var offsetLength = Option.empty[Int]
    reader.eachField { header =>
      reader.fieldId(header) match
        case 2 => val _ = reader.zigZagLong() // file_offset, deprecated
        case 3 => meta = nested(reader)(parseColumnMetaData)
        case 4 => offsetOffset = Some(reader.zigZagLong())
        case 5 => offsetLength = Some(reader.zigZagInt())
        case 6 => columnOffset = Some(reader.zigZagLong())
        case 7 => columnLength = Some(reader.zigZagInt())
        case _ => reader.skip(header & 0x0f)
    }
    val pageIndex = (columnOffset, columnLength, offsetOffset, offsetLength) match
      case (Some(columnsAt), Some(columnsBytes), Some(offsetsAt), Some(offsetsBytes)) =>
        Some(PageIndexLocation(columnsAt, columnsBytes, offsetsAt, offsetsBytes))
      case _ => None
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
    reader.eachField { header =>
      reader.fieldId(header) match
        case 1 => physical = reader.zigZagInt()
        case 2 => reader.skip(Thrift.ListType)
        case 3 => reader.skip(Thrift.ListType)
        case 4 => codec = reader.zigZagInt()
        case 5 => numValues = reader.zigZagLong()
        case 6 => totalUncompressedSize = reader.zigZagLong()
        case 7 => totalCompressedSize = reader.zigZagLong()
        case 9 => dataPageOffset = reader.zigZagLong()
        case 11 => dictionaryPageOffset = Some(reader.zigZagLong())
        case 12 => statistics = Some(nested(reader)(parseStatistics))
        case _ => reader.skip(header & 0x0f)
    }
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
    reader.eachField { header =>
      reader.fieldId(header) match
        case 1 => deprecatedMax = Some(reader.binary())
        case 2 => deprecatedMin = Some(reader.binary())
        case 3 => nullCount = Some(reader.zigZagLong())
        case 5 => valueMax = Some(reader.binary())
        case 6 => valueMin = Some(reader.binary())
        case 7 => maxExact = exactFlag(header, reader)
        case 8 => minExact = exactFlag(header, reader)
        case _ => reader.skip(header & 0x0f)
    }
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
    structList(reader, "Parquet column orders are not a list of structs")(parseColumnOrder)

  /** True when the column order is the empty TYPE_ORDER member. Anything else is undefined. */
  private def parseColumnOrder(reader: ThriftReader): Boolean =
    var defined = false
    reader.eachField { header =>
      if reader.fieldId(header) == 1 then defined = true
      reader.skip(header & 0x0f)
    }
    defined

  /** A compact list of structs. `reason` is the refusal when the element type is not a struct. */
  /** Not in the inline methods: there the compiler names a class that does not exist. */
  private def wrongList(reason: String): Nothing =
    throw ScarletFailure.user(s"requirement failed: $reason")

  private inline def structList[A](reader: ThriftReader, reason: String)(
      inline element: ThriftReader => A,
  ): Vector[A] =
    val (size, kind) = reader.listHeader()
    if kind != Thrift.StructType then wrongList(reason)
    Vector.fill(size)(nested(reader)(element))

  /** Parses one page header at the reader's position; the caller reads a fresh reader per page. */
  def parsePageHeader(reader: ThriftReader): PageHeaderInfo =
    var pageType = -1
    var compressedSize = 0
    var uncompressedSize = 0
    var numValues = 0
    var encoding = ParquetFormat.Plain
    var numNulls = -1
    var numRows = -1
    var definitionLevelByteLength = 0
    var repetitionLevelByteLength = 0
    var isCompressed = true
    var crc = Option.empty[Int]
    reader.eachField { header =>
      reader.fieldId(header) match
        case 1 => pageType = reader.zigZagInt()
        case 2 => uncompressedSize = reader.zigZagInt()
        case 3 => compressedSize = reader.zigZagInt()
        case 4 =>
          // The page CRC: an i32 over the decompressed page bytes, checked by the reader.
          if (header & 0x0f) == Thrift.I32 then crc = Some(reader.zigZagInt())
          else reader.skip(header & 0x0f)
        case 5 =>
          val (values, enc) = nested(reader)(parseDataPageHeaderFields)
          numValues = values
          encoding = enc
        case 7 =>
          // DictionaryPageHeader: num_values; the dictionary itself is PLAIN.
          numValues = nested(reader)(parseDataPageHeaderFields)._1
        case 8 =>
          val v2 = nested(reader)(parseDataPageHeaderV2Fields)
          numValues = v2.numValues
          numNulls = v2.numNulls
          numRows = v2.numRows
          encoding = v2.encoding
          definitionLevelByteLength = v2.definitionLevelByteLength
          repetitionLevelByteLength = v2.repetitionLevelByteLength
          isCompressed = v2.isCompressed
        case _ => reader.skip(header & 0x0f)
    }
    if pageType == ParquetFormat.DataPageV2 && numRows < 0 then
      throw ScarletFailure.user("a v2 data page header has no data_page_header_v2")
    PageHeaderInfo(
      pageType,
      compressedSize,
      uncompressedSize,
      numValues,
      encoding,
      reader.position,
      numNulls,
      numRows,
      definitionLevelByteLength,
      repetitionLevelByteLength,
      isCompressed,
      crc,
    )

  /** One `DataPageHeaderV2` struct: the v2 counts, level lengths, and compression flag. */
  final case class DataPageHeaderV2(
      numValues: Int,
      numNulls: Int,
      numRows: Int,
      encoding: Int,
      definitionLevelByteLength: Int,
      repetitionLevelByteLength: Int,
      isCompressed: Boolean,
  )

  private def parseDataPageHeaderV2Fields(reader: ThriftReader): DataPageHeaderV2 =
    var numValues = -1
    var numNulls = -1
    var numRows = -1
    var encoding = ParquetFormat.Plain
    var definitionLevelByteLength = 0
    var repetitionLevelByteLength = 0
    var isCompressed = true
    reader.eachField { header =>
      reader.fieldId(header) match
        case 1 => numValues = reader.zigZagInt()
        case 2 => numNulls = reader.zigZagInt()
        case 3 => numRows = reader.zigZagInt()
        case 4 => encoding = reader.zigZagInt()
        case 5 => definitionLevelByteLength = reader.zigZagInt()
        case 6 => repetitionLevelByteLength = reader.zigZagInt()
        case 7 =>
          (header & 0x0f) match
            case Thrift.BooleanTrue => isCompressed = true
            case Thrift.BooleanFalse => isCompressed = false
            case other =>
              throw ScarletFailure.user(
                s"a v2 data page header's is_compressed is not a boolean (kind $other)",
              )
        case _ => reader.skip(header & 0x0f)
    }
    if numValues < 0 || numNulls < 0 || numRows < 0 then
      throw ScarletFailure.user(
        "a v2 data page header is missing num_values, num_nulls, or num_rows",
      )
    DataPageHeaderV2(
      numValues,
      numNulls,
      numRows,
      encoding,
      definitionLevelByteLength,
      repetitionLevelByteLength,
      isCompressed,
    )

  /** The num_values and encoding fields shared by the data and dictionary page headers. */
  private def parseDataPageHeaderFields(reader: ThriftReader): (Int, Int) =
    var numValues = 0
    var encoding = ParquetFormat.Plain
    reader.eachField { header =>
      reader.fieldId(header) match
        case 1 => numValues = reader.zigZagInt()
        case 2 => encoding = reader.zigZagInt()
        case _ => reader.skip(header & 0x0f)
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

  /** The FLOAT statistics bound, or none when the bytes are not that physical type. */
  def statFloat(physical: Int, bytes: Array[Byte]): Option[Float] = physical match
    case ParquetFormat.TypeFloat if bytes.length >= 4 =>
      Some(java.lang.Float.intBitsToFloat(Cursor(bytes, 0).littleEndian(4).toInt))
    case _ => None

  /** The DOUBLE statistics bound, or none when the bytes are not that physical type. */
  def statDouble(physical: Int, bytes: Array[Byte]): Option[Double] = physical match
    case ParquetFormat.TypeDouble if bytes.length >= 8 =>
      Some(java.lang.Double.longBitsToDouble(Cursor(bytes, 0).littleEndian(8)))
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
      throw ScarletFailure.user("the column index pages disagree on their length")
    nullCounts.foreach { counts =>
      if counts.length != nullPages.length then
        throw ScarletFailure.user("the column index null counts disagree on their length")
    }
    nullPages.zip(mins.zip(maxs)).zipWithIndex.map { case ((nullPage, (min, max)), index) =>
      PageStats(nullPage, min, max, nullCounts.flatMap(_.lift(index)))
    }

  def parseOffsetIndex(bytes: Array[Byte]): Vector[PageLocation] =
    val reader = ThriftReader(bytes)
    var pages = Vector.empty[PageLocation]
    reader.eachField { header =>
      reader.fieldId(header) match
        case 1 => pages = readPageLocations(reader)
        case _ => reader.skip(header & 0x0f)
    }
    pages

  /** Reads a column-index list, refusing an element kind outside `kindOk` with `reason`. */
  private inline def typedList[A](reader: ThriftReader, reason: String)(
      inline kindOk: Int => Boolean,
      inline read: => A,
  ): Vector[A] =
    val (size, kind) = reader.listHeader()
    if !kindOk(kind) then wrongList(reason)
    (0 until size).map { _ => read }.toVector

  private def readBoolList(reader: ThriftReader): Vector[Boolean] =
    typedList(reader, "a column index boolean list has an unexpected element type")(
      kind => kind == Thrift.BooleanTrue || kind == Thrift.BooleanFalse || kind == Thrift.ByteType,
      reader.unsignedByte() != 0,
    )

  private def readBinaryList(reader: ThriftReader): Vector[Array[Byte]] =
    typedList(reader, "a column index binary list has an unexpected element type")(
      _ == Thrift.Binary,
      reader.binary(),
    )

  private def readLongList(reader: ThriftReader): Vector[Long] =
    typedList(reader, "a column index long list has an unexpected element type")(
      kind => kind == Thrift.I64 || kind == Thrift.I32,
      reader.zigZagLong(),
    )

  private def readPageLocations(reader: ThriftReader): Vector[PageLocation] =
    structList(reader, "an offset index is not a list of page locations")(parsePageLocation)

  private def parsePageLocation(reader: ThriftReader): PageLocation =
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
    PageLocation(offset, compressed, firstRow)
end ParquetMeta
