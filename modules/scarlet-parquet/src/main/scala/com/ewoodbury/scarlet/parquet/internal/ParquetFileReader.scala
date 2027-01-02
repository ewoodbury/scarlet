package com.ewoodbury.scarlet.parquet.internal

import java.io.RandomAccessFile

import scala.util.control.NonFatal

import com.ewoodbury.scarlet.core.internal.*
import com.ewoodbury.scarlet.core.{ColumnKind, TablePredicate}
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
    parts: Map[String, ColumnPart] = Map.empty,
):
  private val groupArray: Array[ParquetMeta.RowGroupMeta] = meta.rowGroups.toArray
  private val leafArray: Array[LeafSchema] =
    if parts.isEmpty then meta.leaves.toArray
    else
      meta.leaves.map { leaf =>
        parts.get(leaf.name).fold(leaf) { part =>
          leaf.copy(shape = leaf.shape.map(_.reading(part)))
        }
      }.toArray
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

  private[parquet] def chunkMeta(g: Int, l: Int): ParquetMeta.ColumnChunkMeta = chunkArrays(g)(l)

  /**
   * The bloom filter bytes of one chunk, when the footer names one. Reads the header first when
   * the length field is absent, then the bitset. Any truncation or damage returns `None`, so the
   * group is kept.
   */
  private[parquet] def bloomBytes(group: Int, leaf: Int): Option[Array[Byte]] =
    try
      val chunk = chunkArrays(group)(leaf)
      chunk.bloomFilterOffset.flatMap { offset =>
        val probe = readRange(offset, 64, s"row group $group, bloom filter")
        val total = chunk.bloomFilterLength
          .filter(v => v >= 0 && v <= (1 << 24))
          .orElse(SplitBlockBloomFilter.totalLength(probe))
        total.flatMap { total =>
          if total > 64 then
            building.add(total.toLong)
            Some(readRange(offset, total, s"row group $group, bloom filter"))
          else Some(probe.take(total))
        }
      }
    catch case NonFatal(_) => None
  private[parquet] def fileLength: Long = file.length()
  private[parquet] def noteDecode(g: Int, l: Int): Unit = onDecode(g, l)
  private[parquet] def readDecompressedPage(
      codec: Int,
      start: Long,
      h: ParquetMeta.PageHeaderInfo,
      w: String,
  ): Array[Byte] =
    readPage(codec, start, h, w)

  /** Reads one row group's columns, by leaf index, into the caller's buffers. */
  def readRowGroup(
      groupIndex: Int,
      leafIndices: Vector[Int],
      buffers: Vector[ColumnBuffer],
  ): Unit =
    leafIndices.zip(buffers).foreach { (leafIndex, buffer) =>
      buffer match
        case nested: NestedBuffer =>
          onDecode(groupIndex, leafIndex)
          nested.read(this, chunkArrays(groupIndex)(leafIndex), groupIndex)
        case _ => readFlat(groupIndex, leafIndex, buffer)
    }

  private def readFlat(groupIndex: Int, leafIndex: Int, buffer: ColumnBuffer): Unit =
    val chunk = chunkArrays(groupIndex)(leafIndex)
    val leaf = leafArray(leafIndex)
    ParquetCompressionCodecs.requireSupported(
      chunk.codec,
      s"row group $groupIndex, column '${leaf.name}'",
    )
    onDecode(groupIndex, leafIndex)
    readChunk(groupIndex, leafIndex, chunk, leaf, buffer)

  /**
   * The dictionary entries of one UTF-8 chunk when every data page is dictionary-encoded. A mixed
   * chunk, a PLAIN chunk, or anything undecidable returns `None`; the normal decode path handles
   * those, so a dictionary filter can never skip a row a PLAIN page would match.
   */
  def dictionaryOf(groupIndex: Int, leafIndex: Int): Option[TextEntries] =
    chunkInfo(groupIndex, leafIndex) match
      case ChunkInfo.HasDictionary(Dictionary.Strings(entries), true) => Some(entries)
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

  def close(): Unit =
    spares.close()
    building.close()
    file.close()

  /**
   * What the columns of the row group being read take until they are handed over: their buffers,
   * the dictionaries, and the page that is decoded. Whoever decodes a group closes it at the end.
   */
  private[parquet] val building = new Reservation(MemoryScope.current)

  /**
   * Runs `body` with one data page reserved, its bytes and a level and an index for each value.
   */
  private def paged(header: ParquetMeta.PageHeaderInfo)(body: => Unit): Unit =
    val bytes = math.max(header.uncompressedSize, 0).toLong + math.max(header.numValues, 0) * 8L
    building.add(bytes)
    body
    building.add(-bytes)

  /**
   * UTF-8 bounds a predicate may use. Deprecated bounds are included only when this leaf's column
   * order is the type order, and a truncated side is omitted.
   */
  def textBounds(groupIndex: Int): Vector[ParquetPageEval.TextBound] =
    chunkArrays(groupIndex)
      .zip(leafArray)
      .zipWithIndex
      .map { case ((chunk, leaf), index) =>
        val (min, max) =
          if leaf.kind == ColumnKind.Utf8 then
            chunk.statistics match
              case Some(stats) =>
                ParquetPageEval.usableText(
                  stats,
                  meta.columnOrders.lift(index).contains(true),
                )
              case None => (None, None)
          else (None, None)
        ParquetPageEval.TextBound(leaf.name, min, max)
      }
      .toVector

  /**
   * Pages to skip, or none when the group has no aligned page index or the predicate cannot drop a
   * page. The mask is one bit per data page, shared by every column.
   */
  def pageMask(groupIndex: Int, predicate: TablePredicate): Option[Vector[Boolean]] =
    alignedPages(groupIndex).flatMap(pages => ParquetPageEval.pageKeep(predicate, pages))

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
    ParquetMeta.statLong(leaf.physical, bytes).map { value =>
      // Bounds are in the leaf's unit; Timestamp and Time statistics compare against micros.
      if leaf.kind == ColumnKind.Timestamp && leaf.timestampMillis then value * 1000L
      else if leaf.kind == ColumnKind.Time && leaf.timeMillis then value * 1000L
      else value
    }

  private var cachedPagesGroup: Int = -1
  private var cachedPages = Option.empty[ParquetPageEval.IndexedPages]

  private def alignedPages(groupIndex: Int): Option[ParquetPageEval.IndexedPages] =
    if groupIndex == cachedPagesGroup then cachedPages
    else
      val loaded = loadAligned(groupIndex)
      cachedPagesGroup = groupIndex
      cachedPages = loaded
      loaded

  private def loadAligned(groupIndex: Int): Option[ParquetPageEval.IndexedPages] =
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
            ParquetPageEval.IndexedPages(
              leafArray.toVector,
              meta.columnOrders,
              locations,
              stats,
              groupArray(groupIndex).numRows,
            ),
          )

  private val HeaderWindow = 1 << 16

  /** Most page headers end within these bytes, which are read first. */
  private val shortWindow = new Array[Byte](512)

  /** The compressed bytes of the page being read; only its decompression reads them. */
  private var packed: Array[Byte] = Array.emptyByteArray

  /** The end of a chunk whose walk starts at `offset`: the advertised size, else the file end. */
  private[parquet] def chunkEndOf(offset: Long, chunk: ParquetMeta.ColumnChunkMeta): Long =
    if chunk.totalCompressedSize > 0 then offset + chunk.totalCompressedSize else file.length()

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
    val chunkEnd = chunkEndOf(offset, chunk)
    var dictionary = Option.empty[Dictionary]
    var remaining = chunk.numValues
    while remaining > 0 do
      if offset >= chunkEnd then
        throw new IllegalArgumentException(
          s"$where: the chunk ends with $remaining of its ${chunk.numValues} values unread",
        )
      val header = readHeader(offset, chunkEnd, where)
      val pageStart = offset + header.headerBytes
      if header.compressedSize.toLong > chunkEnd - pageStart then
        throw new IllegalArgumentException(s"$where: the file ends inside a page")
      header.pageType match
        case ParquetFormat.DictionaryPage =>
          dictionary = cachedDictionary(groupIndex, leafIndex).orElse {
            Some(dictionaryAt(chunk.codec, pageStart, header, leaf, where))
          }
        case ParquetFormat.DataPage | ParquetFormat.DataPageV2 =>
          paged(header) {
            val page = plainPage(chunk.codec, pageStart, header, leaf, where)
            ParquetPageValues.page(where, leaf, buffer, page, header, dictionary)
          }
          remaining -= header.numValues
        case ParquetFormat.IndexPage =>
          throw new IllegalArgumentException(
            s"$where: an index page appears before the data pages",
          )
        case other =>
          throw new IllegalArgumentException(s"$where: page type $other is not supported")
      // A v2 header's compressed_size already covers the level bytes.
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
        if header.pageType != ParquetFormat.DataPage && header.pageType != ParquetFormat.DataPageV2
        then throw new IllegalArgumentException(s"$where: a page index entry is not a data page")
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
        val pageStart = location.offset + header.headerBytes
        paged(header) {
          val page = plainPage(chunk.codec, pageStart, header, leaf, where)
          ParquetPageValues.page(where, leaf, buffer, page, header, dictionary)
        }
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

  private[parquet] def readHeader(
      offset: Long,
      limit: Long,
      where: String,
  ): ParquetMeta.PageHeaderInfo =
    if offset < 0L || offset >= limit then
      throw new IllegalArgumentException(s"$where: a page offset is past the end of its range")
    shortHeader(offset, limit).getOrElse(longHeader(offset, limit, where))

  /** The header at `offset` when all of it is in the first bytes there. */
  private def shortHeader(offset: Long, limit: Long): Option[ParquetMeta.PageHeaderInfo] =
    if limit - offset < shortWindow.length then None
    else
      file.seek(offset)
      if file.read(shortWindow) < shortWindow.length then None
      else
        // A header cut off here either fails to parse or ends past the window.
        try
          Some(ParquetMeta.parsePageHeader(ThriftReader(shortWindow))).filter { header =>
            header.headerBytes <= shortWindow.length && header.compressedSize >= 0 &&
            header.compressedSize <= ParquetCompressionCodecs.MaxPageBytes
          }
        catch case NonFatal(_) => None

  private def longHeader(
      offset: Long,
      limit: Long,
      where: String,
  ): ParquetMeta.PageHeaderInfo =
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

  private[parquet] def loadDictionary(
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
        dictionaryAt(chunk.codec, offset + header.headerBytes, header, leaf, where)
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

  private val spares = new PageSpares

  /** Counts the arrays a pass over `columns` columns decodes into, until this is closed. */
  private[parquet] def working(columns: Int): Unit = spares.working(columns)

  /** Takes back an array from [[readPageAtEnd]] that nothing reads any more. */
  private[parquet] def recycle(page: Array[Byte]): Unit = spares.give(page)

  /**
   * One page's bytes after decompression, at the end of an array that may be longer. The array is
   * used again after [[recycle]].
   */
  private[parquet] def readPageAtEnd(
      codec: Int,
      pageStart: Long,
      header: ParquetMeta.PageHeaderInfo,
      where: String,
  ): Array[Byte] =
    val size = header.uncompressedSize
    ParquetCompressionCodecs.requirePageSize(size, "uncompressed", where)
    val out = spares.take(size)
    fillPage(codec, pageStart, header, out, where)
    out

  /** A page array that nothing reads yet, for [[recycle]] later. */
  private[parquet] def blank(size: Int, label: String, where: String): Array[Byte] =
    ParquetCompressionCodecs.requirePageSize(size, label, where)
    spares.take(size)

  /** Reads the first `size` bytes of a page as they are in the file. */
  private[parquet] def readPacked(
      pageStart: Long,
      into: Array[Byte],
      size: Int,
      where: String,
  ): Unit = readBytes(pageStart, into, 0, size, where)

  /** One data page as version 1 lays it out, with [[ParquetPageForms.encoding]] for its values. */
  private[parquet] def plainPage(
      codec: Int,
      pageStart: Long,
      header: ParquetMeta.PageHeaderInfo,
      leaf: LeafSchema,
      where: String,
  ): Array[Byte] =
    val page =
      if header.pageType == ParquetFormat.DataPageV2 then
        ParquetV2Pages.read(where, leaf, codec, pageStart, header, readBytes)
      else readPage(codec, pageStart, header, where)
    ParquetPageForms.plain(where, leaf, header, page)

  /** One page's bytes after decompression, in an array of exactly their length. */
  private[parquet] def readPage(
      codec: Int,
      pageStart: Long,
      header: ParquetMeta.PageHeaderInfo,
      where: String,
  ): Array[Byte] =
    ParquetCompressionCodecs.requirePageSize(header.uncompressedSize, "uncompressed", where)
    val out = new Array[Byte](header.uncompressedSize)
    fillPage(codec, pageStart, header, out, where)
    out

  /** Reads and decompresses one page into the last bytes of `out`. */
  private def fillPage(
      codec: Int,
      pageStart: Long,
      header: ParquetMeta.PageHeaderInfo,
      out: Array[Byte],
      where: String,
  ): Unit =
    val size = header.compressedSize
    val at = out.length - header.uncompressedSize
    if codec == ParquetFormat.Uncompressed then
      ParquetCompressionCodecs.requireWhole(size, header.uncompressedSize, where)
      readBytes(pageStart, out, at, size, where)
      checkPageCrc(header, out, at, size, where)
    else
      if packed.length < size then
        val length = math.max(size, packed.length * 2)
        spares.count(length, packed.length)
        packed = new Array[Byte](length)
      readBytes(pageStart, packed, 0, size, where)
      checkPageCrc(header, packed, 0, size, where)
      ParquetCompressionCodecs
        .decompress(codec, packed, size, out, at, header.uncompressedSize, where)

  /**
   * The page CRC covers the bytes stored in the file, before decompression and without the header.
   */
  private def checkPageCrc(
      header: ParquetMeta.PageHeaderInfo,
      bytes: Array[Byte],
      at: Int,
      size: Int,
      where: String,
  ): Unit =
    header.crc.foreach { expected =>
      val actual = new java.util.zip.CRC32()
      actual.update(bytes, at, size)
      if actual.getValue.toInt != expected then
        throw ScarletFailure.user(
          s"$where: the page CRC does not match the page stored in the file; the file is damaged",
        )
    }

  private[parquet] def readBytes(
      from: Long,
      into: Array[Byte],
      at: Int,
      size: Int,
      where: String,
  ): Unit =
    file.seek(from)
    if size > 0 && file.read(into, at, size) != size then
      throw new IllegalArgumentException(s"$where: the file ends inside a page")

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
    val chunkEnd = chunkEndOf(start, chunk)
    var offset = start
    var remaining = chunk.numValues
    var dictionaryOnly = true
    var dictionaryStart = -1L
    var dictionaryHeader = Option.empty[ParquetMeta.PageHeaderInfo]
    while remaining > 0 && offset < chunkEnd do
      // A header that cannot be read throws, and the caller then takes the chunk as undecided.
      val header = readHeader(offset, chunkEnd, where)
      val pageStart = offset + header.headerBytes
      if header.compressedSize.toLong > chunkEnd - pageStart then remaining = -1L
      else
        header.pageType match
          case ParquetFormat.DictionaryPage =>
            dictionaryStart = pageStart
            dictionaryHeader = Some(header)
          case ParquetFormat.DataPage | ParquetFormat.DataPageV2 =>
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
          val found = dictionaryAt(chunk.codec, dictionaryStart, header, leaf, where)
          ChunkInfo.HasDictionary(found, dictionaryOnly)
        case _ => ChunkInfo.NoDictionary

  /** Reads the dictionary page at `start`, which stays reserved as long as [[building]]. */
  private[parquet] def dictionaryAt(
      codec: Int,
      start: Long,
      header: ParquetMeta.PageHeaderInfo,
      leaf: LeafSchema,
      where: String,
  ): Dictionary =
    // A dictionary of texts keeps the page, and any other has eight bytes or more for each entry.
    val entries = math.max(header.numValues, 0).toLong
    building.add(math.max(header.uncompressedSize.toLong, 0L) + entries * 8L)
    readDictionary(where, leaf, readPage(codec, start, header, where), header.numValues)

  /**
   * The dictionary page's values, PLAIN-encoded per the physical type. FIXED entries are decimal
   * unscaled values — two's-complement big-endian of the leaf's type length — so they land in the
   * `Ints` kind, which the decimal buffers consume.
   */
  private[parquet] def readDictionary(
      where: String,
      leaf: LeafSchema,
      stored: Array[Byte],
      entries: Int,
  ): Dictionary =
    val page = ParquetPageForms.dictionary(where, leaf, stored, entries)
    val cursor = Cursor(page, 0)
    def decimalFits(values: Array[Long]): Boolean = leaf.kind match
      case ColumnKind.Decimal(precision, _) => WideInput.decimalsFitDense(values, precision)
      case _ => false

    leaf.physical match
      case ParquetFormat.TypeInt32 =>
        val values = PlainCodecs.widenedInts(page, 0, entries)
        Dictionary.Ints(values, decimalFits(values))
      case ParquetFormat.TypeInt64 =>
        val values = PlainCodecs.longs(page, 0, entries)
        Dictionary.Ints(values, decimalFits(values))
      case ParquetFormat.TypeDouble =>
        val values = PlainCodecs.doubles(page, 0, entries)
        Dictionary.Doubles(values)
      case ParquetFormat.TypeFloat =>
        val values = PlainCodecs.floats(page, 0, entries)
        Dictionary.Floats(values)
      case ParquetFormat.TypeBoolean =>
        val values = new Array[Boolean](entries)
        var at = 0
        PlainCodecs.readBool(cursor, entries, v => { values(at) = v; at += 1 })
        Dictionary.Bools(values)
      case ParquetFormat.TypeByteArray =>
        if leaf.kind == ColumnKind.Utf8 then
          Dictionary.Strings(TextEntries.of(page, entries, where))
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
          leaf.kind match
            case ColumnKind.Decimal(precision, _) if precision > DecimalRules.MaxPrecision =>
              val highs = new Array[Long](entries)
              val lows = new Array[Long](entries)
              var at = 0
              while at < entries do
                val (high, low) = PlainCodecs.readFixed128(cursor, byteLength)
                highs(at) = high
                lows(at) = low
                at += 1
              Dictionary.Wides(highs, lows)
            case _ =>
              val values = new Array[Long](entries)
              var at = 0
              PlainCodecs.readFixed(cursor, byteLength, entries, v => { values(at) = v; at += 1 })
              Dictionary.Ints(values, decimalFits(values))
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
    val chunkEnd = chunkEndOf(offset, chunk)
    var dictionary = Option.empty[Dictionary]
    var base = 0
    var next = 0
    while next < count do
      val header = readHeader(offset, chunkEnd, where)
      val start = offset + header.headerBytes
      header.pageType match
        case ParquetFormat.DictionaryPage =>
          dictionary = loadDictionary(groupIndex, leafIndex, chunk, leaf, where)
        case ParquetFormat.DataPage | ParquetFormat.DataPageV2 =>
          val end = base + header.numValues
          val from = next
          while next < count && rows(next) < end do next += 1
          if next > from then
            paged(header) {
              val page = plainPage(chunk.codec, start, header, leaf, where)
              pickPage(where, leaf, buffer, page, header, dictionary, rows, from, next, base)
            }
          base = end
        case other =>
          throw new IllegalArgumentException(s"$where: page type $other is not supported")
      // A v2 header's compressed_size already covers the level bytes.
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
      val (levels, end) = Rle.decodeIntsEnd(page, 4, total, 1)
      if end != valueStart then
        throw new IllegalArgumentException(
          s"$where: the definition-level section decodes to $end bytes, its length says $valueStart",
        )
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
    ParquetPageForms.encoding(header) match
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
        ParquetPageValues.writeDictionary(where, leaf, buffer, dict, picked, levels, full, live)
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
        ParquetPageValues.decodePlain(where, leaf, buffer, compact, 0, levels, full, live)
      case other =>
        throw new IllegalArgumentException(s"$where: value encoding $other is not supported")

end ParquetFileReader
