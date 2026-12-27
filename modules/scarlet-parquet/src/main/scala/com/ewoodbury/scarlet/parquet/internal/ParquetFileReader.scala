package com.ewoodbury.scarlet.parquet.internal

import java.io.RandomAccessFile
import java.nio.charset.StandardCharsets

import scala.util.control.NonFatal

import com.ewoodbury.scarlet.core.{BinaryBytes, ColumnKind, TablePredicate}
import com.ewoodbury.scarlet.parquet.ColumnStatistics

/**
 * The Parquet file behind [[ParquetReader]]: one random-access handle, the decoded footer, and the
 * row-group decoder. A row group decodes column chunk by column chunk, one page at a time,
 * straight into the caller's column buffers, so memory is bounded by the row group and the page,
 * never by the file. Dictionary pages decode once per chunk; definition levels split nulls from
 * values in one interleaved pass, so null slots land in row order. Page payloads may be
 * UNCOMPRESSED, SNAPPY, or ZSTD; other codecs are refused by name.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[parquet] final class ParquetFileReader(
    val path: java.nio.file.Path,
    val file: RandomAccessFile,
    val meta: ParquetMeta.FileMeta,
    onDecode: (Int, Int) => Unit = (_, _) => (),
):
  private val groupArray: Array[ParquetMeta.RowGroupMeta] = meta.rowGroups.toArray
  private val leafArray: Array[LeafSchema] = meta.leaves.toArray
  private val chunkArrays: Array[Array[ParquetMeta.ColumnChunkMeta]] =
    meta.rowGroups.map(_.chunks.toArray).toArray
  private var cachedGroup: Int = -1
  private val cachedChunkInfo: Array[ChunkInfo] =
    Array.fill(leafArray.length)(ChunkInfo.Uninspected)

  def groupCount: Int = groupArray.length

  def numRows(groupIndex: Int): Long = groupArray(groupIndex).numRows

  /**
   * The file's leaf for a column index, so a buffer can pick its decode from the file's own type.
   */
  def leafOf(index: Int): LeafSchema = leafArray(index)

  /** Reads one row group's columns, by leaf index, into the caller's buffers. */
  def readRowGroup(
      groupIndex: Int,
      leafIndices: Vector[Int],
      buffers: Vector[ColumnBuffer],
  ): Unit =
    leafIndices.zip(buffers).foreach { (leafIndex, buffer) =>
      val chunk = chunkArrays(groupIndex)(leafIndex)
      val leaf = leafArray(leafIndex)
      ParquetCompressionCodecs.requireSupported(
        chunk.codec,
        s"row group $groupIndex, column '${leaf.name}'",
      )
      onDecode(groupIndex, leafIndex)
      readChunk(groupIndex, leafIndex, chunk, leaf, buffer)
    }

  /**
   * The dictionary entries of one UTF-8 chunk when every data page is dictionary-encoded. A mixed
   * chunk, a PLAIN chunk, or anything undecidable returns `None`; the normal decode path handles
   * those, so a dictionary filter can never skip a row a PLAIN page would match.
   */
  def dictionaryOf(groupIndex: Int, leafIndex: Int): Option[Array[String]] =
    chunkInfo(groupIndex, leafIndex) match
      case ChunkInfo.HasDictionary(Dictionary.Strings(values), true) => Some(values)
      case _ => None

  /**
   * The statistics of one row group's columns, in leaf order, for filter pushdown. Integer-like
   * columns (INT32, INT64, decimals) carry the min/max bound as a long; other kinds carry none, so
   * a filter never skips a group on a bound the file does not really give.
   */
  def statisticsOf(groupIndex: Int): Vector[ColumnStatistics] =
    groupArray(groupIndex).chunks.zip(leafArray.toVector).map { (chunk, leaf) =>
      val stats = chunk.statistics
      ColumnStatistics(
        leaf.name,
        groupArray(groupIndex).numRows,
        stats.flatMap(_.nullCount),
        stats.flatMap(_.minBytes).flatMap(bytes => boundOf(leaf, bytes)),
        stats.flatMap(_.maxBytes).flatMap(bytes => boundOf(leaf, bytes)),
      )
    }

  def close(): Unit = file.close()

  /**
   * UTF-8 bounds a predicate may use. Deprecated bounds are included only when this leaf's column
   * order is the type order, and a truncated side is omitted.
   */
  def textBounds(groupIndex: Int): Vector[ParquetPredicateEval.TextBound] =
    chunkArrays(groupIndex)
      .zip(leafArray)
      .zipWithIndex
      .map { case ((chunk, leaf), index) =>
        val (min, max) =
          if leaf.kind == ColumnKind.Utf8 then
            chunk.statistics match
              case Some(stats) =>
                ParquetPredicateEval.usableText(
                  stats,
                  meta.columnOrders.lift(index).contains(true),
                )
              case None => (None, None)
          else (None, None)
        ParquetPredicateEval.TextBound(leaf.name, min, max)
      }
      .toVector

  /**
   * Pages to skip, or none when the group has no aligned page index or the predicate cannot drop a
   * page. The mask is one bit per data page, shared by every column.
   */
  def pageMask(groupIndex: Int, predicate: TablePredicate): Option[Vector[Boolean]] =
    alignedPages(groupIndex).flatMap(pages => ParquetPredicateEval.pageKeep(predicate, pages))

  /**
   * Reads one row group, skipping data pages the mask marks false. A group whose indexes do not
   * line up falls back to reading every page, so columns stay in the same row order.
   */
  def readRowGroupPages(
      groupIndex: Int,
      leafIndices: Vector[Int],
      buffers: Vector[ColumnBuffer],
      keep: Vector[Boolean],
  ): Unit =
    alignedPages(groupIndex) match
      case Some(pages)
          if pages.locations.forall(_.length == keep.length) && keep.exists(_ == false) =>
        leafIndices.zip(buffers).foreach { (leafIndex, buffer) =>
          val chunk = chunkArrays(groupIndex)(leafIndex)
          val leaf = leafArray(leafIndex)
          ParquetCompressionCodecs.requireSupported(
            chunk.codec,
            s"row group $groupIndex, column '${leaf.name}'",
          )
          onDecode(groupIndex, leafIndex)
          val pageLocations = pages.locations
            .lift(leafIndex)
            .getOrElse(
              throw new IllegalArgumentException(
                s"row group $groupIndex: column $leafIndex has no page index",
              ),
            )
          readKeptChunk(groupIndex, leafIndex, chunk, leaf, buffer, pageLocations, keep)
        }
      case _ => readRowGroup(groupIndex, leafIndices, buffers)

  /** The statistics bound of an integer-like column; other kinds and short byte runs give none. */
  private def boundOf(leaf: LeafSchema, bytes: Array[Byte]): Option[Long] =
    ParquetMeta.statLong(leaf.physical, bytes)

  private var cachedPagesGroup: Int = -1
  private var cachedPages = Option.empty[ParquetPredicateEval.IndexedPages]

  private def alignedPages(groupIndex: Int): Option[ParquetPredicateEval.IndexedPages] =
    if groupIndex == cachedPagesGroup then cachedPages
    else
      val loaded = loadAligned(groupIndex)
      cachedPagesGroup = groupIndex
      cachedPages = loaded
      loaded

  private def loadAligned(groupIndex: Int): Option[ParquetPredicateEval.IndexedPages] =
    val chunks = chunkArrays(groupIndex)
    if chunks.exists(_.pageIndex.isEmpty) then None
    else
      val where = s"row group $groupIndex"
      val locations = chunks.toVector.map { chunk =>
        val index = chunk.pageIndex.getOrElse(
          throw new IllegalArgumentException(s"$where: a column is missing its page index"),
        )
        ParquetMeta.parseOffsetIndex(readRange(index.offsetOffset, index.offsetLength, where))
      }
      val reference =
        locations.headOption.getOrElse(Vector.empty[ParquetMeta.PageLocation]).map(_.firstRow)
      if locations.isEmpty || locations.exists(_.map(_.firstRow) != reference) then None
      else
        val stats = chunks.toVector.map { chunk =>
          val index = chunk.pageIndex.getOrElse(
            throw new IllegalArgumentException(s"$where: a column is missing its column index"),
          )
          ParquetMeta.parseColumnIndex(readRange(index.columnOffset, index.columnLength, where))
        }
        if stats.exists(_.length != reference.length) then None
        else
          Some(
            ParquetPredicateEval.IndexedPages(
              leafArray.toVector,
              meta.columnOrders,
              locations,
              stats,
              groupArray(groupIndex).numRows,
            ),
          )

  private val HeaderWindow = 1 << 16

  private def readChunk(
      groupIndex: Int,
      leafIndex: Int,
      chunk: ParquetMeta.ColumnChunkMeta,
      leaf: LeafSchema,
      buffer: ColumnBuffer,
  ): Unit =
    val where = s"row group $groupIndex, column '${leaf.name}'"
    val before = buffer.rows
    var offset = chunk.dictionaryPageOffset.getOrElse(chunk.dataPageOffset)
    val advertised = chunk.totalCompressedSize
    val chunkEnd = if advertised > 0 then offset + advertised else file.length()
    var dictionary = Option.empty[Dictionary]
    var remaining = chunk.numValues
    while remaining > 0 do
      if offset >= chunkEnd then
        throw new IllegalArgumentException(
          s"$where: the chunk ends with $remaining of its ${chunk.numValues} values unread",
        )
      file.seek(offset)
      val window = new Array[Byte](math.min(HeaderWindow.toLong, chunkEnd - offset).toInt)
      val read = file.read(window)
      if read < window.length then
        throw new IllegalArgumentException(s"$where: the file ends inside a page header")
      val header = ParquetMeta.parsePageHeader(ThriftReader(window))
      if header.headerBytes > read then
        throw new IllegalArgumentException(s"$where: the page header exceeds the read window")
      val pageStart = offset + header.headerBytes
      ParquetCompressionCodecs.requirePageSize(header.compressedSize, "compressed", where)
      if header.compressedSize.toLong > chunkEnd - pageStart then
        throw new IllegalArgumentException(s"$where: the file ends inside a page")
      header.pageType match
        case ParquetFormat.DictionaryPage =>
          dictionary = cachedDictionary(groupIndex, leafIndex).orElse {
            val compressed = readPagePayload(pageStart, header, where)
            val page = ParquetCompressionCodecs.decompress(
              chunk.codec,
              compressed,
              header.uncompressedSize,
              where,
            )
            Some(readDictionary(where, leaf, page, header.numValues))
          }
        case ParquetFormat.DataPage =>
          val compressed = readPagePayload(pageStart, header, where)
          val page = ParquetCompressionCodecs.decompress(
            chunk.codec,
            compressed,
            header.uncompressedSize,
            where,
          )
          readDataPage(where, leaf, buffer, page, header, dictionary)
          remaining -= header.numValues
        case ParquetFormat.DataPageV2 =>
          throw new IllegalArgumentException(s"$where: v2 data pages are not supported")
        case ParquetFormat.IndexPage =>
          throw new IllegalArgumentException(
            s"$where: an index page appears before the data pages",
          )
        case other =>
          throw new IllegalArgumentException(s"$where: page type $other is not supported")
      offset = offset + header.headerBytes + header.compressedSize

    if buffer.rows - before != chunk.numValues.toInt then
      throw new IllegalArgumentException(
        s"$where: the chunk decoded ${buffer.rows - before} values, its metadata advertises " +
          s"${chunk.numValues}",
      )

  /**
   * Reads only the data pages `keep` marks. Skipped pages are not touched. The dictionary page is
   * read only when a kept page is dictionary-encoded. The decoded row count is the kept pages'
   * values, not the chunk's full value count.
   */
  private def readKeptChunk(
      groupIndex: Int,
      leafIndex: Int,
      chunk: ParquetMeta.ColumnChunkMeta,
      leaf: LeafSchema,
      buffer: ColumnBuffer,
      locations: Vector[ParquetMeta.PageLocation],
      keep: Vector[Boolean],
  ): Unit =
    val where = s"row group $groupIndex, column '${leaf.name}'"
    val before = buffer.rows
    var expected = 0
    var dictionary = Option.empty[Dictionary]
    locations.zipWithIndex.foreach { (location, index) =>
      if keep.lift(index).contains(true) then
        val limit = location.offset + location.compressedSize
        val header = readHeader(location.offset, limit, where)
        if header.pageType != ParquetFormat.DataPage then
          throw new IllegalArgumentException(s"$where: a page index entry is not a data page")
        if header.headerBytes + header.compressedSize > location.compressedSize then
          throw new IllegalArgumentException(
            s"$where: a page is larger than its offset index entry",
          )
        val rows = pageSpan(locations, index, chunk.numValues)
        if header.numValues.toLong != rows then
          throw new IllegalArgumentException(
            s"$where: a page holds ${header.numValues} values, its offset index covers $rows",
          )
        if header.encoding == ParquetFormat.RleDictionary ||
          header.encoding == ParquetFormat.PlainDictionary
        then
          dictionary = dictionary.orElse(loadDictionary(groupIndex, leafIndex, chunk, leaf, where))
        val compressed = readPagePayload(location.offset + header.headerBytes, header, where)
        val page = ParquetCompressionCodecs.decompress(
          chunk.codec,
          compressed,
          header.uncompressedSize,
          where,
        )
        readDataPage(where, leaf, buffer, page, header, dictionary)
        expected += header.numValues
    }
    if buffer.rows - before != expected then
      throw new IllegalArgumentException(
        s"$where: the kept pages decoded ${buffer.rows - before} values, expected $expected",
      )

  private def pageSpan(
      locations: Vector[ParquetMeta.PageLocation],
      index: Int,
      numValues: Long,
  ): Long =
    val start = locations.lift(index).map(_.firstRow).getOrElse(0L)
    val end = locations.lift(index + 1).map(_.firstRow).getOrElse(numValues)
    end - start

  private def readHeader(offset: Long, limit: Long, where: String): ParquetMeta.PageHeaderInfo =
    if offset >= limit then
      throw new IllegalArgumentException(s"$where: a page offset is past the end of its range")
    file.seek(offset)
    val window = new Array[Byte](math.min(HeaderWindow.toLong, limit - offset).toInt)
    val read = file.read(window)
    if read < window.length then
      throw new IllegalArgumentException(s"$where: the file ends inside a page header")
    val header = ParquetMeta.parsePageHeader(ThriftReader(window))
    if header.headerBytes > read then
      throw new IllegalArgumentException(s"$where: the page header exceeds the read window")
    ParquetCompressionCodecs.requirePageSize(header.compressedSize, "compressed", where)
    header

  private def loadDictionary(
      groupIndex: Int,
      leafIndex: Int,
      chunk: ParquetMeta.ColumnChunkMeta,
      leaf: LeafSchema,
      where: String,
  ): Option[Dictionary] =
    cachedDictionary(groupIndex, leafIndex).orElse {
      chunk.dictionaryPageOffset.map { offset =>
        val header = readHeader(offset, file.length(), where)
        if header.pageType != ParquetFormat.DictionaryPage then
          throw new IllegalArgumentException(
            s"$where: the dictionary offset is not a dictionary page",
          )
        val compressed = readPagePayload(offset + header.headerBytes, header, where)
        val page = ParquetCompressionCodecs.decompress(
          chunk.codec,
          compressed,
          header.uncompressedSize,
          where,
        )
        readDictionary(where, leaf, page, header.numValues)
      }
    }

  private def readRange(offset: Long, length: Int, where: String): Array[Byte] =
    if length < 0 then
      throw new IllegalArgumentException(s"$where: a page index length is negative")
    file.seek(offset)
    val bytes = new Array[Byte](length)
    val read = file.read(bytes)
    if read != length then
      throw new IllegalArgumentException(s"$where: the page index is truncated")
    bytes

  private def readPagePayload(
      pageStart: Long,
      header: ParquetMeta.PageHeaderInfo,
      where: String,
  ): Array[Byte] =
    file.seek(pageStart)
    val compressed = new Array[Byte](header.compressedSize)
    val pageRead = file.read(compressed)
    if pageRead != header.compressedSize then
      throw new IllegalArgumentException(s"$where: the file ends inside a page")
    compressed

  private def cachedDictionary(groupIndex: Int, leafIndex: Int): Option[Dictionary] =
    if groupIndex != cachedGroup then None
    else
      cachedChunkInfo(leafIndex) match
        case ChunkInfo.HasDictionary(found, _) => Some(found)
        case _ => None

  private def chunkInfo(groupIndex: Int, leafIndex: Int): ChunkInfo =
    if groupIndex != cachedGroup then
      cachedGroup = groupIndex
      var index = 0
      while index < cachedChunkInfo.length do
        cachedChunkInfo(index) = ChunkInfo.Uninspected
        index += 1
    cachedChunkInfo(leafIndex) match
      case ChunkInfo.Uninspected =>
        val inspected = inspectChunk(groupIndex, leafIndex)
        cachedChunkInfo(leafIndex) = inspected
        inspected
      case found => found

  /**
   * Walks one chunk's page headers without reading any data page payload, decodes its dictionary
   * page when present, and records whether every data page is dictionary-encoded. Any malformed or
   * unsupported page leaves the chunk to the normal decode path.
   */
  private def inspectChunk(groupIndex: Int, leafIndex: Int): ChunkInfo =
    val chunk = chunkArrays(groupIndex)(leafIndex)
    val leaf = leafArray(leafIndex)
    if leaf.kind != ColumnKind.Utf8 then ChunkInfo.NoDictionary
    else
      chunk.dictionaryPageOffset match
        case None => ChunkInfo.NoDictionary
        case Some(start) =>
          try inspectDictionaryChunk(groupIndex, chunk, leaf, start)
          catch case NonFatal(_) => ChunkInfo.NoDictionary

  private def inspectDictionaryChunk(
      groupIndex: Int,
      chunk: ParquetMeta.ColumnChunkMeta,
      leaf: LeafSchema,
      start: Long,
  ): ChunkInfo =
    val where = s"row group $groupIndex, column '${leaf.name}'"
    val advertised = chunk.totalCompressedSize
    val chunkEnd = if advertised > 0 then start + advertised else file.length()
    var offset = start
    var remaining = chunk.numValues
    var dictionaryOnly = true
    var dictionaryStart = -1L
    var dictionaryHeader = Option.empty[ParquetMeta.PageHeaderInfo]
    while remaining > 0 && offset < chunkEnd do
      file.seek(offset)
      val window = new Array[Byte](math.min(HeaderWindow.toLong, chunkEnd - offset).toInt)
      val read = file.read(window)
      if read != window.length then remaining = -1L
      else
        val header = ParquetMeta.parsePageHeader(ThriftReader(window))
        if header.headerBytes > read then remaining = -1L
        else
          val pageStart = offset + header.headerBytes
          ParquetCompressionCodecs.requirePageSize(header.compressedSize, "compressed", where)
          if header.compressedSize.toLong > chunkEnd - pageStart then remaining = -1L
          else
            header.pageType match
              case ParquetFormat.DictionaryPage =>
                dictionaryStart = pageStart
                dictionaryHeader = Some(header)
              case ParquetFormat.DataPage =>
                if header.encoding != ParquetFormat.RleDictionary &&
                  header.encoding != ParquetFormat.PlainDictionary
                then dictionaryOnly = false
                remaining -= header.numValues
              case _ =>
                dictionaryOnly = false
                remaining = -1L
            offset = pageStart + header.compressedSize
    if remaining != 0 then ChunkInfo.NoDictionary
    else
      dictionaryHeader match
        case Some(header) if dictionaryStart >= 0L =>
          val compressed = readPagePayload(dictionaryStart, header, where)
          val page = ParquetCompressionCodecs.decompress(
            chunk.codec,
            compressed,
            header.uncompressedSize,
            where,
          )
          val found = readDictionary(where, leaf, page, header.numValues)
          ChunkInfo.HasDictionary(found, dictionaryOnly)
        case _ => ChunkInfo.NoDictionary

  /**
   * The dictionary page's values, PLAIN-encoded per the physical type. FIXED entries are decimal
   * unscaled values — two's-complement big-endian of the leaf's type length — so they land in the
   * `Ints` kind, which the decimal buffers consume.
   */
  private def readDictionary(
      where: String,
      leaf: LeafSchema,
      page: Array[Byte],
      entries: Int,
  ): Dictionary =
    val cursor = Cursor(page, 0)
    leaf.physical match
      case ParquetFormat.TypeInt32 =>
        val values = new Array[Long](entries)
        var at = 0
        PlainCodecs.readInt32(cursor, entries, v => { values(at) = v.toLong; at += 1 })
        Dictionary.Ints(values)
      case ParquetFormat.TypeInt64 =>
        val values = new Array[Long](entries)
        var at = 0
        PlainCodecs.readInt64(cursor, entries, v => { values(at) = v; at += 1 })
        Dictionary.Ints(values)
      case ParquetFormat.TypeDouble =>
        val values = new Array[Double](entries)
        var at = 0
        PlainCodecs.readDouble(cursor, entries, v => { values(at) = v; at += 1 })
        Dictionary.Doubles(values)
      case ParquetFormat.TypeFloat =>
        val values = new Array[Float](entries)
        var at = 0
        PlainCodecs.readFloat(cursor, entries, v => { values(at) = v; at += 1 })
        Dictionary.Floats(values)
      case ParquetFormat.TypeBoolean =>
        val values = new Array[Boolean](entries)
        var at = 0
        PlainCodecs.readBool(cursor, entries, v => { values(at) = v; at += 1 })
        Dictionary.Bools(values)
      case ParquetFormat.TypeByteArray =>
        if leaf.kind == ColumnKind.Utf8 then
          val values = new Array[String](entries)
          var at = 0
          while at < entries do
            val length = cursor.littleEndian(4).toInt
            values(at) = new String(cursor.bytes, cursor.position, length, StandardCharsets.UTF_8)
            cursor.advance(length)
            at += 1
          Dictionary.Strings(values)
        else
          val values = new Array[Array[Byte]](entries)
          var at = 0
          PlainCodecs.readByteArray(cursor, entries, v => { values(at) = v; at += 1 })
          Dictionary.Texts(values)
      case ParquetFormat.TypeFixed =>
        // FIXED dictionary entries are two's-complement big-endian of the leaf's type length:
        // decimal unscaled values land in `Ints`, and a uuid leaf is FIXED(16) as two longs.
        val byteLength = leaf.typeLength.getOrElse(
          throw new IllegalArgumentException(s"$where: a FIXED leaf without a type length"),
        )
        val available = cursor.bytes.length - cursor.position
        if available < entries * byteLength then
          throw new IllegalArgumentException(
            s"$where: the dictionary page holds $available bytes, not $entries FIXED values of " +
              s"$byteLength bytes",
          )
        if leaf.kind == ColumnKind.Uuid then
          val msbs = new Array[Long](entries)
          val lssbs = new Array[Long](entries)
          var at = 0
          while at < entries do
            msbs(at) = PlainCodecs.readFixedLong(cursor, 8)
            lssbs(at) = PlainCodecs.readFixedLong(cursor, 8)
            at += 1
          Dictionary.Uuids(msbs, lssbs)
        else
          val values = new Array[Long](entries)
          var at = 0
          PlainCodecs.readFixed(cursor, byteLength, entries, v => { values(at) = v; at += 1 })
          Dictionary.Ints(values)
      case other =>
        throw new IllegalArgumentException(
          s"$where: dictionary entries of physical type $other are not supported",
        )

  /** Whether [[readSelected]] covers this leaf. */
  def selectable(leafIndex: Int): Boolean =
    val leaf = leafArray(leafIndex)
    leaf.kind != ColumnKind.Uuid && (leaf.physical match
      case ParquetFormat.TypeInt32 | ParquetFormat.TypeInt64 | ParquetFormat.TypeDouble |
          ParquetFormat.TypeFloat | ParquetFormat.TypeByteArray | ParquetFormat.TypeFixed =>
        true
      case _ => false)

  /** Decodes only `rows` (ascending, first `count`); a page holding none is not decompressed. */
  def readSelected(
      groupIndex: Int,
      leafIndex: Int,
      buffer: ColumnBuffer,
      rows: Array[Int],
      count: Int,
  ): Unit =
    val chunk = chunkArrays(groupIndex)(leafIndex)
    val leaf = leafArray(leafIndex)
    val where = s"row group $groupIndex, column '${leaf.name}'"
    ParquetCompressionCodecs.requireSupported(chunk.codec, where)
    onDecode(groupIndex, leafIndex)
    var offset = chunk.dictionaryPageOffset.getOrElse(chunk.dataPageOffset)
    val chunkEnd =
      if chunk.totalCompressedSize > 0 then offset + chunk.totalCompressedSize else file.length()
    var dictionary = Option.empty[Dictionary]
    var base = 0
    var next = 0
    while next < count do
      val header = readHeader(offset, chunkEnd, where)
      val start = offset + header.headerBytes
      header.pageType match
        case ParquetFormat.DictionaryPage =>
          dictionary = loadDictionary(groupIndex, leafIndex, chunk, leaf, where)
        case ParquetFormat.DataPage =>
          val end = base + header.numValues
          val from = next
          while next < count && rows(next) < end do next += 1
          if next > from then
            val page = ParquetCompressionCodecs.decompress(
              chunk.codec,
              readPagePayload(start, header, where),
              header.uncompressedSize,
              where,
            )
            pickPage(where, leaf, buffer, page, header, dictionary, rows, from, next, base)
          base = end
        case other =>
          throw new IllegalArgumentException(s"$where: page type $other is not supported")
      offset = start + header.compressedSize
    if buffer.rows != count then
      throw new IllegalArgumentException(s"$where: selected ${buffer.rows} of $count rows")

  private def pickPage(
      where: String,
      leaf: LeafSchema,
      buffer: ColumnBuffer,
      page: Array[Byte],
      header: ParquetMeta.PageHeaderInfo,
      dictionary: Option[Dictionary],
      rows: Array[Int],
      from: Int,
      until: Int,
      base: Int,
  ): Unit =
    val total = header.numValues
    val n = until - from
    // Value slot of each picked row, -1 when null.
    val slots = new Array[Int](n)
    var values = total
    var valueStart = 0
    var full = true
    if leaf.optional then
      val length = Cursor(page, 0).littleEndian(4).toInt
      valueStart = 4 + length
    if leaf.optional && !Rle.allOnes(page, 4, total) then
      val levels = Rle.decodeInts(page, 4, total, 1)
      var row = 0
      var slot = 0
      var at = 0
      while row < total do
        if at < n && rows(from + at) - base == row then
          slots(at) = if levels(row) == 1 then slot else -1
          if levels(row) != 1 then full = false
          at += 1
        slot += levels(row)
        row += 1
      values = slot
    else
      var at = 0
      while at < n do
        slots(at) = rows(from + at) - base
        at += 1
    val levels =
      if full then Array.emptyIntArray
      else
        val out = new Array[Int](n)
        var at = 0
        while at < n do
          out(at) = if slots(at) >= 0 then 1 else 0
          at += 1
        out
    var live = 0
    var at = 0
    while at < n do
      if slots(at) >= 0 then
        slots(live) = slots(at)
        live += 1
      at += 1
    header.encoding match
      case ParquetFormat.RleDictionary | ParquetFormat.PlainDictionary =>
        val dict = dictionary.getOrElse(
          throw new IllegalArgumentException(
            s"$where: a dictionary-encoded page has no dictionary",
          ),
        )
        val picked = new Array[Int](live)
        if live > 0 then
          val codes = Rle.decodeInts(page, valueStart + 1, values, page(valueStart) & 0xff)
          at = 0
          while at < live do
            picked(at) = codes(slots(at))
            at += 1
        writeDictionary(where, leaf, buffer, dict, picked, levels, full, live)
      case ParquetFormat.Plain =>
        val width = leaf.physical match
          case ParquetFormat.TypeInt32 | ParquetFormat.TypeFloat => 4
          case ParquetFormat.TypeInt64 | ParquetFormat.TypeDouble => 8
          case ParquetFormat.TypeFixed => leaf.typeLength.getOrElse(0)
          case _ => 0
        val compact =
          if width > 0 then
            val out = new Array[Byte](live * width)
            at = 0
            while at < live do
              System.arraycopy(page, valueStart + slots(at) * width, out, at * width, width)
              at += 1
            out
          else
            val starts = new Array[Int](live)
            var bytes = 0
            var pos = valueStart
            var slot = 0
            at = 0
            while at < live do
              val size = 4 + ((page(pos) & 0xff) | ((page(pos + 1) & 0xff) << 8) |
                ((page(pos + 2) & 0xff) << 16) | ((page(pos + 3) & 0xff) << 24))
              if slots(at) == slot then
                starts(at) = pos
                bytes += size
                at += 1
              pos += size
              slot += 1
            val out = new Array[Byte](bytes)
            var to = 0
            at = 0
            while at < live do
              val p = starts(at)
              val size = 4 + ((page(p) & 0xff) | ((page(p + 1) & 0xff) << 8) |
                ((page(p + 2) & 0xff) << 16) | ((page(p + 3) & 0xff) << 24))
              System.arraycopy(page, p, out, to, size)
              to += size
              at += 1
            out
        decodePlain(where, leaf, buffer, compact, 0, levels, full, live)
      case other =>
        throw new IllegalArgumentException(s"$where: value encoding $other is not supported")

  /**
   * One data page: definition levels first (when the leaf is optional), then the values, and the
   * two interleave into the buffer in one pass so null slots land in row order.
   */
  private def readDataPage(
      where: String,
      leaf: LeafSchema,
      buffer: ColumnBuffer,
      page: Array[Byte],
      header: ParquetMeta.PageHeaderInfo,
      dictionary: Option[Dictionary],
  ): Unit =
    val count = header.numValues
    if count > 0 then
      // A data page v1 length-prefixes its definition-level section: four little-endian bytes of
      // byte count, then the RLE/bit-packed runs at bit width one for a flat optional leaf.
      val defLength =
        if leaf.optional then
          val length = Cursor(page, 0).littleEndian(4).toInt
          if length < 0 || 4 + length > page.length then
            throw new IllegalArgumentException(
              s"$where: the definition-level section claims $length bytes, past the end of the page",
            )
          length
        else 0
      val ones = leaf.optional && defLength >= 2 && Rle.allOnes(page, 4, count)
      val levels =
        if leaf.optional && !ones then Rle.decodeInts(page, 4, count, 1) else Array.emptyIntArray
      var nonNull = 0
      if leaf.optional && !ones then
        var index = 0
        while index < count do
          if levels(index) == 1 then nonNull += 1
          index += 1
      else nonNull = count
      val allPresent = nonNull == count
      val valueStart = if leaf.optional then 4 + defLength else 0
      header.encoding match
        case ParquetFormat.Plain =>
          leaf.physical match
            case ParquetFormat.TypeBoolean =>
              // Boolean PLAIN packs bits; decode the run into its own array first.
              val values = new Array[Boolean](nonNull)
              var at = 0
              val cursor = Cursor(page, valueStart)
              PlainCodecs.readBool(cursor, nonNull, v => { values(at) = v; at += 1 })
              if allPresent then
                var row = 0
                while row < count do
                  addBool(where, buffer, values(row))
                  row += 1
              else walkLevels(buffer, levels)(slot => addBool(where, buffer, values(slot)))
            case _ =>
              decodePlain(where, leaf, buffer, page, valueStart, levels, allPresent, nonNull)
        case ParquetFormat.RleDictionary | ParquetFormat.PlainDictionary =>
          val dict = dictionary.getOrElse(
            throw new IllegalArgumentException(
              s"$where: a dictionary-encoded page has no dictionary",
            ),
          )
          // Dictionary indices are RLE/bit-packed hybrid runs prefixed by one byte holding
          // their bit width; it is not derived from the dictionary size.
          if nonNull > 0 && valueStart >= page.length then
            throw new IllegalArgumentException(
              s"$where: a dictionary-encoded page ends before its index bit-width byte",
            )
          val indexWidth = if nonNull > 0 then page(valueStart) & 0xff else 0
          if indexWidth > 32 then
            throw new IllegalArgumentException(
              s"$where: dictionary index bit width $indexWidth is above 32",
            )
          val indices = Rle.decodeInts(page, valueStart + 1, nonNull, indexWidth)
          writeDictionary(where, leaf, buffer, dict, indices, levels, allPresent, nonNull)
        case other =>
          throw new IllegalArgumentException(
            s"$where: value encoding $other is not supported; this reader reads PLAIN and " +
              "RLE_DICTIONARY pages",
          )

  /** Writes dictionary indices into the matching typed buffer, validating each index. */
  private inline def emitDictionary(
      where: String,
      buffer: ColumnBuffer,
      size: Int,
      indices: Array[Int],
      levels: Array[Int],
      allPresent: Boolean,
      nonNull: Int,
  )(inline emit: Int => Unit): Unit =
    if allPresent then
      var slot = 0
      while slot < nonNull do
        val index = indices(slot)
        if java.lang.Integer.compareUnsigned(index, size) >= 0 then
          throw new IllegalArgumentException(
            s"$where: dictionary index $index is outside the $size-entry dictionary",
          )
        emit(index)
        slot += 1
    else
      var slot = 0
      var row = 0
      while row < levels.length do
        if levels(row) == 0 then buffer.addAbsent()
        else
          val index = indices(slot)
          if java.lang.Integer.compareUnsigned(index, size) >= 0 then
            throw new IllegalArgumentException(
              s"$where: dictionary index $index is outside the $size-entry dictionary",
            )
          emit(index)
          slot += 1
        row += 1

  private def writeDictionary(
      where: String,
      leaf: LeafSchema,
      buffer: ColumnBuffer,
      dict: Dictionary,
      indices: Array[Int],
      levels: Array[Int],
      allPresent: Boolean,
      nonNull: Int,
  ): Unit =
    (leaf.physical, dict, buffer) match
      case (ParquetFormat.TypeInt32, Dictionary.Ints(values), typed: Int32Buffer) =>
        if allPresent then typed.addIndexedInts(values, indices, nonNull, where)
        else
          emitDictionary(where, buffer, dict.size, indices, levels, allPresent, nonNull)(index =>
            typed.add(values(index).toInt),
          )
      case (ParquetFormat.TypeInt32, Dictionary.Ints(values), typed: DecimalBuffer) =>
        if allPresent then typed.addIndexedLongs(values, indices, nonNull, where)
        else
          emitDictionary(where, buffer, dict.size, indices, levels, allPresent, nonNull)(index =>
            typed.add(values(index)),
          )
      case (ParquetFormat.TypeInt32, Dictionary.Ints(values), typed: DateBuffer) =>
        if allPresent then typed.addIndexedInts(values, indices, nonNull, where)
        else
          emitDictionary(where, buffer, dict.size, indices, levels, allPresent, nonNull)(index =>
            typed.add(values(index).toInt),
          )
      case (ParquetFormat.TypeInt64, Dictionary.Ints(values), typed: Int64Buffer) =>
        if allPresent then typed.addIndexedLongs(values, indices, nonNull, where)
        else
          emitDictionary(where, buffer, dict.size, indices, levels, allPresent, nonNull)(index =>
            typed.add(values(index)),
          )
      case (ParquetFormat.TypeInt64, Dictionary.Ints(values), typed: DecimalBuffer) =>
        if allPresent then typed.addIndexedLongs(values, indices, nonNull, where)
        else
          emitDictionary(where, buffer, dict.size, indices, levels, allPresent, nonNull)(index =>
            typed.add(values(index)),
          )
      case (ParquetFormat.TypeInt64, Dictionary.Ints(values), typed: TimestampBuffer) =>
        emitDictionary(where, buffer, dict.size, indices, levels, allPresent, nonNull)(index =>
          typed.add(values(index)),
        )
      case (ParquetFormat.TypeDouble, Dictionary.Doubles(values), typed: Float64Buffer) =>
        emitDictionary(where, buffer, dict.size, indices, levels, allPresent, nonNull)(index =>
          typed.add(values(index)),
        )
      case (ParquetFormat.TypeFloat, Dictionary.Floats(values), typed: Float32Buffer) =>
        emitDictionary(where, buffer, dict.size, indices, levels, allPresent, nonNull)(index =>
          typed.add(values(index)),
        )
      case (ParquetFormat.TypeBoolean, Dictionary.Bools(values), typed: BoolBuffer) =>
        emitDictionary(where, buffer, dict.size, indices, levels, allPresent, nonNull)(index =>
          typed.add(values(index)),
        )
      case (ParquetFormat.TypeByteArray, Dictionary.Strings(values), typed: Utf8Buffer) =>
        if allPresent then typed.addIndexedStrings(values, indices, nonNull, where)
        else
          emitDictionary(where, buffer, dict.size, indices, levels, allPresent, nonNull)(index =>
            typed.addFromDictionary(values, index),
          )
      case (ParquetFormat.TypeByteArray, Dictionary.Texts(values), typed: BinaryBuffer) =>
        emitDictionary(where, buffer, dict.size, indices, levels, allPresent, nonNull)(index =>
          typed.add(BinaryBytes(values(index))),
        )
      case (ParquetFormat.TypeByteArray, Dictionary.Texts(values), typed: Utf8Buffer) =>
        emitDictionary(where, buffer, dict.size, indices, levels, allPresent, nonNull)(index =>
          typed.add(new String(values(index), StandardCharsets.UTF_8)),
        )
      case (ParquetFormat.TypeFixed, Dictionary.Ints(values), typed: Int64Buffer) =>
        if allPresent then typed.addIndexedLongs(values, indices, nonNull, where)
        else
          emitDictionary(where, buffer, dict.size, indices, levels, allPresent, nonNull)(index =>
            typed.add(values(index)),
          )
      case (ParquetFormat.TypeFixed, Dictionary.Ints(values), typed: DecimalBuffer) =>
        if allPresent then typed.addIndexedLongs(values, indices, nonNull, where)
        else
          emitDictionary(where, buffer, dict.size, indices, levels, allPresent, nonNull)(index =>
            typed.add(values(index)),
          )
      case (ParquetFormat.TypeFixed, Dictionary.Ints(values), typed: TimestampBuffer) =>
        emitDictionary(where, buffer, dict.size, indices, levels, allPresent, nonNull)(index =>
          typed.add(values(index)),
        )
      case (ParquetFormat.TypeFixed, Dictionary.Uuids(msbs, lssbs), typed: UuidBuffer) =>
        emitDictionary(where, buffer, dict.size, indices, levels, allPresent, nonNull)(index =>
          typed.add(msbs(index), lssbs(index)),
        )
      case _ =>
        var check = 0
        while check < nonNull do
          val index = indices(check)
          if java.lang.Integer.compareUnsigned(index, dict.size) >= 0 then
            throw new IllegalArgumentException(
              s"$where: dictionary index $index is outside the ${dict.size}-entry dictionary",
            )
          check += 1
        if allPresent then
          var slot = 0
          while slot < nonNull do
            addFromDictionary(where, leaf, buffer, dict, indices(slot))
            slot += 1
        else
          walkLevels(buffer, levels)(slot =>
            addFromDictionary(where, leaf, buffer, dict, indices(slot)),
          )

  private inline def forPlain(
      buffer: ColumnBuffer,
      levels: Array[Int],
      allPresent: Boolean,
      nonNull: Int,
  )(inline readOne: => Unit): Unit =
    if allPresent then
      var slot = 0
      while slot < nonNull do
        readOne
        slot += 1
    else
      var row = 0
      while row < levels.length do
        if levels(row) == 0 then buffer.addAbsent()
        else readOne
        row += 1

  private def decodePlain(
      where: String,
      leaf: LeafSchema,
      buffer: ColumnBuffer,
      page: Array[Byte],
      valueStart: Int,
      levels: Array[Int],
      allPresent: Boolean,
      nonNull: Int,
  ): Unit =
    val cursor = Cursor(page, valueStart)
    leaf.physical match
      case ParquetFormat.TypeInt32 =>
        buffer match
          case typed: Int32Buffer =>
            if allPresent then typed.addPlainInts(page, valueStart, nonNull)
            else
              forPlain(buffer, levels, allPresent, nonNull)(
                typed.add(cursor.littleEndian(4).toInt),
              )
          case typed: DecimalBuffer =>
            if allPresent then typed.addPlainInt32s(page, valueStart, nonNull)
            else
              forPlain(buffer, levels, allPresent, nonNull)(
                typed.add(cursor.littleEndian(4).toInt.toLong),
              )
          case typed: DateBuffer =>
            if allPresent then typed.addPlainInts(page, valueStart, nonNull)
            else
              forPlain(buffer, levels, allPresent, nonNull)(
                typed.add(cursor.littleEndian(4).toInt),
              )
          case _ => addInt(where, buffer, 0)
      case ParquetFormat.TypeInt64 =>
        buffer match
          case typed: Int64Buffer =>
            if allPresent then typed.addPlainLongs(page, valueStart, nonNull)
            else forPlain(buffer, levels, allPresent, nonNull)(typed.add(cursor.littleEndian(8)))
          case typed: DecimalBuffer =>
            if allPresent then typed.addPlainLongs(page, valueStart, nonNull)
            else forPlain(buffer, levels, allPresent, nonNull)(typed.add(cursor.littleEndian(8)))
          case typed: TimestampBuffer =>
            forPlain(buffer, levels, allPresent, nonNull)(typed.add(cursor.littleEndian(8)))
          case _ => addLong(where, buffer, 0L)
      case ParquetFormat.TypeDouble =>
        buffer match
          case typed: Float64Buffer =>
            forPlain(buffer, levels, allPresent, nonNull)(
              typed.add(java.lang.Double.longBitsToDouble(cursor.littleEndian(8))),
            )
          case _ => addDouble(where, buffer, 0.0)
      case ParquetFormat.TypeFloat =>
        buffer match
          case typed: Float32Buffer =>
            forPlain(buffer, levels, allPresent, nonNull)(
              typed.add(java.lang.Float.intBitsToFloat(cursor.littleEndian(4).toInt)),
            )
          case _ => addFloat(where, buffer, 0.0f)
      case ParquetFormat.TypeByteArray =>
        buffer match
          case typed: BinaryBuffer =>
            forPlain(buffer, levels, allPresent, nonNull) {
              val length = cursor.littleEndian(4).toInt
              val bytes =
                java.util.Arrays.copyOfRange(
                  cursor.bytes,
                  cursor.position,
                  cursor.position + length,
                )
              cursor.advance(length)
              typed.add(BinaryBytes.ofStored(bytes))
            }
          case typed: Utf8Buffer =>
            forPlain(buffer, levels, allPresent, nonNull) {
              val length = cursor.littleEndian(4).toInt
              val value = new String(cursor.bytes, cursor.position, length, StandardCharsets.UTF_8)
              cursor.advance(length)
              typed.add(value)
            }
          case _ => addText(where, buffer, "")
      case ParquetFormat.TypeFixed =>
        val byteLength = leaf.typeLength.getOrElse(
          throw new IllegalArgumentException(s"$where: a FIXED leaf without a type length"),
        )
        buffer match
          case typed: UuidBuffer =>
            forPlain(buffer, levels, allPresent, nonNull) {
              val bytes = PlainCodecs.readFixedBytes(cursor, byteLength)
              typed.add(bigEndian(bytes, 0), bigEndian(bytes, 8))
            }
          case typed: Int64Buffer =>
            forPlain(buffer, levels, allPresent, nonNull)(
              typed.add(PlainCodecs.readFixedLong(cursor, byteLength)),
            )
          case typed: DecimalBuffer =>
            forPlain(buffer, levels, allPresent, nonNull)(
              typed.add(PlainCodecs.readFixedLong(cursor, byteLength)),
            )
          case typed: TimestampBuffer =>
            forPlain(buffer, levels, allPresent, nonNull)(
              typed.add(PlainCodecs.readFixedLong(cursor, byteLength)),
            )
          case _ => addLong(where, buffer, 0L)
      case other =>
        throw new IllegalArgumentException(
          s"$where: PLAIN values of physical type $other are not supported",
        )

  /**
   * Walks the definition levels: absent levels add null slots, present levels run `present` with
   * the present-value ordinal.
   */
  private def walkLevels(buffer: ColumnBuffer, levels: Array[Int])(
      present: Int => Unit,
  ): Unit =
    var slot = 0
    var index = 0
    while index < levels.length do
      if levels(index) == 0 then buffer.addAbsent()
      else
        present(slot)
        slot += 1
      index += 1

  private def addFromDictionary(
      where: String,
      leaf: LeafSchema,
      buffer: ColumnBuffer,
      dict: Dictionary,
      index: Int,
  ): Unit =
    (leaf.physical, dict) match
      case (ParquetFormat.TypeInt32, Dictionary.Ints(values)) =>
        addInt(where, buffer, values(index).toInt)
      case (ParquetFormat.TypeInt64, Dictionary.Ints(values)) =>
        addLong(where, buffer, values(index))
      case (ParquetFormat.TypeDouble, Dictionary.Doubles(values)) =>
        addDouble(where, buffer, values(index))
      case (ParquetFormat.TypeFloat, Dictionary.Floats(values)) =>
        addFloat(where, buffer, values(index))
      case (ParquetFormat.TypeBoolean, Dictionary.Bools(values)) =>
        addBool(where, buffer, values(index))
      case (ParquetFormat.TypeByteArray, Dictionary.Strings(values)) =>
        buffer match
          case typed: Utf8Buffer => typed.addFromDictionary(values, index)
          case _ =>
            throw new IllegalArgumentException(
              s"$where: the dictionary kind does not match the leaf's physical type",
            )
      case (ParquetFormat.TypeByteArray, Dictionary.Texts(values)) =>
        buffer match
          case _: BinaryBuffer => addBinary(where, buffer, BinaryBytes(values(index)))
          case typed: Utf8Buffer => typed.add(new String(values(index), StandardCharsets.UTF_8))
          case _ =>
            throw new IllegalArgumentException(
              s"$where: the dictionary kind does not match the leaf's physical type",
            )
      case (ParquetFormat.TypeFixed, Dictionary.Ints(values)) =>
        addLong(where, buffer, values(index))
      case (ParquetFormat.TypeFixed, Dictionary.Uuids(msbs, lssbs)) =>
        addUuid(where, buffer, msbs(index), lssbs(index))
      case _ =>
        throw new IllegalArgumentException(
          s"$where: the dictionary kind does not match the leaf's physical type",
        )

  private def addInt(where: String, buffer: ColumnBuffer, value: Int): Unit =
    buffer match
      case typed: Int32Buffer => typed.add(value)
      case typed: DecimalBuffer => typed.add(value.toLong)
      case typed: DateBuffer => typed.add(value)
      case _ =>
        throw new IllegalArgumentException(s"$where: INT32 data meets ${buffer.name}'s kind")

  private def addLong(where: String, buffer: ColumnBuffer, value: Long): Unit =
    buffer match
      case typed: Int64Buffer => typed.add(value)
      case typed: DecimalBuffer => typed.add(value)
      case typed: TimestampBuffer => typed.add(value)
      case _ =>
        throw new IllegalArgumentException(s"$where: INT64 data meets ${buffer.name}'s kind")

  private def addDouble(where: String, buffer: ColumnBuffer, value: Double): Unit = buffer match
    case typed: Float64Buffer => typed.add(value)
    case _ =>
      throw new IllegalArgumentException(s"$where: DOUBLE data meets ${buffer.name}'s kind")

  private def addFloat(where: String, buffer: ColumnBuffer, value: Float): Unit = buffer match
    case typed: Float32Buffer => typed.add(value)
    case _ => throw new IllegalArgumentException(s"$where: FLOAT data meets ${buffer.name}'s kind")

  private def addBool(where: String, buffer: ColumnBuffer, value: Boolean): Unit = buffer match
    case typed: BoolBuffer => typed.add(value)
    case _ =>
      throw new IllegalArgumentException(s"$where: BOOLEAN data meets ${buffer.name}'s kind")

  private def addText(where: String, buffer: ColumnBuffer, value: String): Unit = buffer match
    case typed: Utf8Buffer => typed.add(value)
    case _ =>
      throw new IllegalArgumentException(s"$where: BYTE_ARRAY data meets ${buffer.name}'s kind")

  private def addBinary(where: String, buffer: ColumnBuffer, value: BinaryBytes): Unit =
    buffer.match
      case typed: BinaryBuffer => typed.add(value)
      case _ =>
        throw new IllegalArgumentException(s"$where: BYTE_ARRAY data meets ${buffer.name}'s kind")

  private def addUuid(where: String, buffer: ColumnBuffer, msb: Long, lsb: Long): Unit =
    buffer.match
      case typed: UuidBuffer => typed.add(msb, lsb)
      case _ =>
        throw new IllegalArgumentException(s"$where: FIXED data meets ${buffer.name}'s kind")

  /** The big-endian 64-bit value of the eight bytes of `bytes` from `from`. */
  private def bigEndian(bytes: Array[Byte], from: Int): Long =
    bytes.slice(from, from + 8).foldLeft(0L)((acc, b) => (acc << 8) | (b.toLong & 0xff))

end ParquetFileReader
