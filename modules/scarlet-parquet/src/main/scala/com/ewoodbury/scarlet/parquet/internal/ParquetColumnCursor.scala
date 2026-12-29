package com.ewoodbury.scarlet.parquet.internal

import java.nio.charset.StandardCharsets

import com.ewoodbury.scarlet.core.{BinaryBytes, ColumnField, ColumnKind}

private object ParquetColumnCursor:

  /** A Snappy page is decompressed this many bytes at a time. */
  private val PageStep = 1 << 16

/**
 * Stateful page-by-page cursor for one column chunk of a Parquet row group. Decodes in bounded
 * chunks into a reused [[ReusableChunk]], skips unread pages without decompressing when no rows
 * survive, and reports `noteDecode` lazily on the first actual page read.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[parquet] final class ParquetColumnCursor(
    reader: ParquetFileReader,
    groupIndex: Int,
    val leafIndex: Int,
    val field: ColumnField,
    split: Option[SplitGroup] = None,
):
  import ParquetColumnCursor.*

  val leaf: LeafSchema = reader.leafOf(leafIndex)
  private val chunk: ParquetMeta.ColumnChunkMeta = reader.chunkMeta(groupIndex, leafIndex)
  private val where: String = s"row group $groupIndex, column '${leaf.name}'"
  private var offset: Long = chunk.dictionaryPageOffset.getOrElse(chunk.dataPageOffset)
  private val chunkEnd: Long =
    if chunk.totalCompressedSize > 0 then offset + chunk.totalCompressedSize else reader.fileLength
  private var remainingInChunk: Long = chunk.numValues
  private var decodedNotified: Boolean = false
  private var dictionary: Option[Dictionary] = None
  // A dictionary page that was passed before anything needed it.
  private var passed = Option.empty[(Long, ParquetMeta.PageHeaderInfo)]

  // Current decompressed page state
  private var open = Option.empty[OpenPage]
  private var openAt: Long = 0L
  private var page: Array[Byte] = Array.emptyByteArray
  private var pageFrom: Int = 0
  // The page's bytes before `ready` are known to be decompressed.
  private var ready: Int = 0
  // A search for text goes no further than this. Rows after it may be another worker's to read.
  private var searched: Int = 0
  private var pageEncoding: Int = -1
  private var pageRow: Int = 0
  private var pageTotal: Int = 0
  private var pageAllPresent: Boolean = true
  private val defCursor: RleCursor = new RleCursor
  private val dictCursor: RleCursor = new RleCursor
  private var plainPos: Int = 0
  // How many values of the page are before `plainPos`. Kept only for the texts of a split group.
  private var plainValue: Int = 0
  private var plainBools: Array[Boolean] = Array.emptyBooleanArray
  private var plainBoolSlot: Int = 0

  // Reused per-cursor scratch arrays (at most ChunkSize)
  private var scratchLevels: Array[Int] = Array.emptyIntArray
  private var scratchCodes: Array[Int] = Array.emptyIntArray

  private def notifyDecodeOnce(): Unit =
    if !decodedNotified then
      ParquetCompressionCodecs.requireSupported(chunk.codec, where)
      if split.forall(_.notes(leafIndex)) then reader.noteDecode(groupIndex, leafIndex)
      decodedNotified = true

  private def ensureScratchLevels(n: Int): Array[Int] =
    if scratchLevels.length < n then scratchLevels = new Array[Int](n)
    scratchLevels

  private def ensureScratchCodes(n: Int): Array[Int] =
    if scratchCodes.length < n then scratchCodes = new Array[Int](n)
    scratchCodes

  private def pageRemaining: Int = pageTotal - pageRow

  /** Loads the next DataPage (decompressing it) and positions at row 0 of that page. */
  private def loadNextPage(): Unit =
    notifyDecodeOnce()
    var loaded = false
    while !loaded do
      if remainingInChunk <= 0L || offset >= chunkEnd then
        throw new IllegalArgumentException(
          s"$where: the chunk ends with $remainingInChunk of its ${chunk.numValues} values unread",
        )
      val header = reader.readHeader(offset, chunkEnd, where)
      val pageStart = offset + header.headerBytes
      if header.compressedSize.toLong > chunkEnd - pageStart then
        throw new IllegalArgumentException(s"$where: the file ends inside a page")
      offset = pageStart + header.compressedSize
      header.pageType match
        case ParquetFormat.DictionaryPage =>
          passed = Some((pageStart, header))
          findDictionary()
        case ParquetFormat.DataPage =>
          initDataPage(pageStart, header)
          remainingInChunk -= header.numValues
          loaded = true
        case ParquetFormat.DataPageV2 =>
          throw new IllegalArgumentException(s"$where: v2 data pages are not supported")
        case ParquetFormat.IndexPage =>
          throw new IllegalArgumentException(
            s"$where: an index page appears before the data pages",
          )
        case other =>
          throw new IllegalArgumentException(s"$where: page type $other is not supported")

  private def findDictionary(): Unit =
    def read = reader.loadDictionary(groupIndex, leafIndex, chunk, leaf, where).orElse {
      passed.map { (start, header) =>
        val raw = reader.readDecompressedPage(chunk.codec, start, header, where)
        reader.readDictionary(where, leaf, raw, header.numValues)
      }
    }
    dictionary = split.fold(read)(_.dictionary(leafIndex)(read))

  /** Gives the page back. The cursor reads nothing of it after this. */
  def release(): Unit =
    val held = open
    open = None
    page = Array.emptyByteArray
    pageTotal = 0
    pageRow = 0
    ready = 0
    held.foreach(last => split.fold(last.close())(_.leave(openAt)))

  /** Loads the page, whole unless it is a long Snappy page of plain values. */
  private def openPage(start: Long, header: ParquetMeta.PageHeaderInfo): OpenPage =
    val size = header.uncompressedSize
    if chunk.codec == ParquetFormat.Snappy && header.encoding == ParquetFormat.Plain &&
      leaf.physical != ParquetFormat.TypeBoolean && size > PageStep
    then
      val out = reader.blank(size, "uncompressed", where)
      val packed = reader.blank(header.compressedSize, "compressed", where)
      reader.readPacked(start, packed, header.compressedSize, where)
      ParquetCompressionCodecs.named(where) {
        OpenPage.snappy(packed, header.compressedSize, out, size, reader.spares)
      }
    else OpenPage.whole(reader.readPageAtEnd(chunk.codec, start, header, where), reader.spares)

  /** Decompresses the page at least up to index `end`, in steps that stay in the CPU cache. */
  private def need(end: Long): Unit =
    if end > ready.toLong && ready < page.length then
      val goal = math.min(math.max(end, ready.toLong + PageStep), page.length.toLong).toInt
      open.foreach(held => ready = ParquetCompressionCodecs.named(where)(held.fill(goal)))

  /** Decompresses the page up to the end of its next `values` plain values. */
  private def needPlain(values: Int): Unit =
    searched = page.length
    if ready < page.length || split.isDefined then
      if leaf.physical == ParquetFormat.TypeByteArray then
        val at = passTexts(plainPos, values)
        need(at.toLong)
        // A value that ends past the page is refused when it is read.
        if split.isDefined && at >= 0 then searched = at
      else need(plainPos.toLong + values.toLong * fixedWidth)

  private def initDataPage(start: Long, header: ParquetMeta.PageHeaderInfo): Unit =
    release()
    java.util.Arrays.fill(likeHits, -1)
    val from = chunk.numValues - remainingInChunk
    val held = split.fold(openPage(start, header))(
      _.page(start, from, from + header.numValues)(openPage(start, header)),
    )
    openAt = start
    open = Some(held)
    ready = held.ready
    val raw = held.bytes
    page = raw
    // The page ends where its array ends, so a read past the page fails.
    val first = raw.length - header.uncompressedSize
    pageFrom = first
    if leaf.optional then need(first + 4L)
    pageEncoding = header.encoding
    pageRow = 0
    plainValue = 0
    pageTotal = header.numValues
    if pageTotal == 0 then
      pageAllPresent = true
      plainPos = 0
    else
      val defLength =
        if leaf.optional then
          val length = Cursor(raw, first).littleEndian(4).toInt
          if length < 0 || length > header.uncompressedSize - 4 then
            throw new IllegalArgumentException(
              s"$where: the definition-level section claims $length bytes, past the end of the page",
            )
          length
        else 0
      if leaf.optional then need(first + 4L + defLength)
      val ones = leaf.optional && defLength >= 2 && Rle.allOnes(raw, first + 4, pageTotal)
      pageAllPresent = !leaf.optional || ones
      if !pageAllPresent then defCursor.reset(raw, first + 4, 1)
      val valueStart = if leaf.optional then first + 4 + defLength else first
      pageEncoding match
        case ParquetFormat.Plain =>
          plainPos = valueStart
          if leaf.physical == ParquetFormat.TypeBoolean then
            val nonNull = countPageNonNull(raw)
            val bits = new Array[Boolean](nonNull)
            var at = 0
            val cur = Cursor(raw, valueStart)
            PlainCodecs.readBool(cur, nonNull, v => { bits(at) = v; at += 1 })
            plainBools = bits
            plainBoolSlot = 0
        case ParquetFormat.RleDictionary | ParquetFormat.PlainDictionary =>
          if dictionary.isEmpty then
            throw new IllegalArgumentException(
              s"$where: a dictionary-encoded page has no dictionary",
            )
          if valueStart < raw.length then
            val indexWidth = raw(valueStart) & 0xff
            if indexWidth > 32 then
              throw new IllegalArgumentException(
                s"$where: dictionary index bit width $indexWidth is above 32",
              )
            dictCursor.reset(raw, valueStart + 1, indexWidth)
          else dictCursor.reset(raw, valueStart, 0)
        case other =>
          throw new IllegalArgumentException(s"$where: value encoding $other is not supported")

  private def countPageNonNull(raw: Array[Byte]): Int =
    if pageAllPresent then pageTotal
    else
      val levels = Rle.decodeInts(raw, pageFrom + 4, pageTotal, 1)
      var nonNull = 0
      var i = 0
      while i < pageTotal do
        if levels(i) == 1 then nonNull += 1
        i += 1
      nonNull

  /**
   * Skips `count` rows. Whole unread DataPages are skipped by reading only their headers without
   * decompressing their payloads.
   */
  def skip(count: Int): Unit =
    var left = count
    if left > 0 && pageRemaining > 0 then
      val take = math.min(left, pageRemaining)
      skipInCurrentPage(take)
      left -= take
    while left > 0 do
      if remainingInChunk <= 0L || offset >= chunkEnd then
        throw new IllegalArgumentException(
          s"$where: the chunk ends with $remainingInChunk of its ${chunk.numValues} values unread",
        )
      val header = reader.readHeader(offset, chunkEnd, where)
      val pageStart = offset + header.headerBytes
      if header.compressedSize.toLong > chunkEnd - pageStart then
        throw new IllegalArgumentException(s"$where: the file ends inside a page")
      offset = pageStart + header.compressedSize
      header.pageType match
        case ParquetFormat.DictionaryPage =>
          // Loaded only if a later page is read.
          passed = Some((pageStart, header))
        case ParquetFormat.DataPage =>
          if header.numValues <= left then
            // Skip whole page without decompressing!
            left -= header.numValues
            remainingInChunk -= header.numValues
          else
            notifyDecodeOnce()
            if (header.encoding == ParquetFormat.RleDictionary ||
                header.encoding == ParquetFormat.PlainDictionary) && dictionary.isEmpty
            then findDictionary()
            initDataPage(pageStart, header)
            remainingInChunk -= header.numValues
            skipInCurrentPage(left)
            left = 0
        case other =>
          throw new IllegalArgumentException(s"$where: page type $other is not supported")

  private def skipInCurrentPage(take: Int): Unit =
    if take == pageRemaining then pageRow = pageTotal
    else
      val nonNull =
        if pageAllPresent then take
        else
          val lv = ensureScratchLevels(take)
          defCursor.decode(lv, 0, take)
          var c = 0
          var i = 0
          while i < take do
            if lv(i) == 1 then c += 1
            i += 1
          c
      pageEncoding match
        case ParquetFormat.RleDictionary | ParquetFormat.PlainDictionary =>
          if nonNull > 0 then dictCursor.skip(nonNull)
        case ParquetFormat.Plain =>
          skipPlain(nonNull)
        case _ => ()
      pageRow += take

  private def skipPlain(nonNull: Int): Unit =
    if nonNull > 0 then
      leaf.physical match
        case ParquetFormat.TypeInt32 | ParquetFormat.TypeFloat => plainPos += nonNull * 4
        case ParquetFormat.TypeInt64 | ParquetFormat.TypeDouble => plainPos += nonNull * 8
        case ParquetFormat.TypeFixed =>
          val w = leaf.typeLength.getOrElse(0)
          plainPos += nonNull * w
        case ParquetFormat.TypeBoolean => plainBoolSlot += nonNull
        case ParquetFormat.TypeByteArray =>
          plainPos = passTexts(plainPos, nonNull)
        case _ => ()

  /** Where the text `count` after the one at `from` starts. */
  private def passTexts(from: Int, count: Int): Int =
    if split.isDefined then open.fold(from)(passMarked(_, from, count))
    else
      var at = from
      var i = 0
      while i < count do
        at = nextText(at)
        i += 1
      at

  /** [[passTexts]] from the last text that some worker has marked, marking those after it. */
  private def passMarked(held: OpenPage, from: Int, count: Int): Int =
    val end = plainValue + count
    val known = held.markBefore(end)
    val jumps = known > plainValue
    var value = if jumps then known else plainValue
    var at = if jumps then held.markedAt(known) else from
    while value < end do
      if value % OpenPage.MarkStep == 0 then held.mark(value, at)
      at = nextText(at)
      value += 1
    plainValue = end
    at

  /** Where the value after the one at `at` starts. A length below zero would step backwards. */
  private def nextText(at: Int): Int =
    need(at + 4L)
    val length = Rle.IntView.get(page, at): Int
    if length < 0 then
      throw new IllegalArgumentException(s"$where: a value has a length of $length")
    at + 4 + length

  /**
   * Decodes the next `count` rows into `out`. When `codesOnlyIfDict` is true and all `count` rows
   * come from a single dictionary page, `out.codesOnly` stays true and values are not
   * materialized.
   */
  def decodeChunk(count: Int, out: ReusableChunk, codesOnlyIfDict: Boolean): Unit =
    out.reset(count)
    if count > 0 then decodeChunkNonEmpty(count, out, codesOnlyIfDict)

  private def decodeChunkNonEmpty(count: Int, out: ReusableChunk, codesOnlyIfDict: Boolean): Unit =
    if pageRemaining == 0 then loadNextPage()
    if count <= pageRemaining && isDictPage then
      decodeDictSlice(out, 0, count, codesOnlyIfDict)
      pageRow += count
    else if plainUtf8Gate(out, count) then
      val _ = out.ensureLikeMask()
      if likeHits.length < out.likeCount then likeHits = Array.fill(out.likeCount)(-1)
      out.likeApply = true
      decodePlainSlice(out, 0, count)
      out.likeApply = false
      out.likeMasked = true
      pageRow += count
    else if count <= pageRemaining && pageEncoding == ParquetFormat.Plain then
      decodePlainSlice(out, 0, count)
      pageRow += count
    else
      // Spans page boundary: decode piece by piece.
      var filled = 0
      var stayCoded = codesOnlyIfDict
      while filled < count do
        if pageRemaining == 0 then loadNextPage()
        val take = math.min(count - filled, pageRemaining)
        if isDictPage then
          val sameDict = (out.dictionary, dictionary) match
            case (None, _) => true
            case (Some(a), Some(b)) => a eq b
            case _ => false
          if stayCoded && !sameDict then
            // Different dictionary mid-chunk: materialize what we decoded so far.
            if filled > 0 then
              out.dictionary.foreach(d =>
                out.expandDictionary(d, out.codes, 0, filled, out.allPresent),
              )
            stayCoded = false
            out.codesOnly = false
            out.dictionary = None
          decodeDictSlice(out, filled, take, stayCoded)
        else
          if stayCoded && filled > 0 then
            out.dictionary.foreach(d =>
              out.expandDictionary(d, out.codes, 0, filled, out.allPresent),
            )
          stayCoded = false
          out.codesOnly = false
          out.dictionary = None
          decodePlainSlice(out, filled, take)
        pageRow += take
        filled += take

  /**
   * [[decodeChunk]] for a caller that reads only rows `sel(0 until selCount)`. A few rows of one
   * dictionary page are decoded alone; the other rows then hold some valid entry of that
   * dictionary, or an old value once expanded.
   */
  def decodeChunkAt(
      count: Int,
      sel: Array[Int],
      selCount: Int,
      out: ReusableChunk,
      codesOnlyIfDict: Boolean,
  ): Unit =
    if selCount > 0 && sparse(count, selCount) then
      if pageRemaining == 0 then loadNextPage()
      if count <= pageRemaining && pageAllPresent && isDictPage then
        val dict = dictionary.getOrElse(
          throw new IllegalArgumentException(
            s"$where: a dictionary-encoded page has no dictionary",
          ),
        )
        out.reset(count)
        val codes = out.ensureCodes()
        java.util.Arrays.fill(codes, 0, count, 0)
        dictCursor.decodeAt(codes, sel, selCount, count)
        validateCodes(codes, 0, count, dict.size)
        out.dictionary = dictionary
        out.codesOnly = true
        if !codesOnlyIfDict then out.materializeAt(sel, selCount)
        pageRow += count
      else decodeChunk(count, out, codesOnlyIfDict)
    else decodeChunk(count, out, codesOnlyIfDict)

  /** Whether reading the selected codes one by one costs less than unpacking all of them. */
  private def sparse(count: Int, selCount: Int): Boolean = selCount <= count / 3

  private def isDictPage: Boolean =
    pageEncoding == ParquetFormat.RleDictionary || pageEncoding == ParquetFormat.PlainDictionary

  /** One whole PLAIN UTF-8 page, and this decode was asked to match `LIKE` on the bytes. */
  private def plainUtf8Gate(out: ReusableChunk, count: Int): Boolean =
    out.likeRequested && count <= pageRemaining && pageEncoding == ParquetFormat.Plain &&
      leaf.physical == ParquetFormat.TypeByteArray && field.kind == ColumnKind.Utf8

  private def decodeDictSlice(
      out: ReusableChunk,
      dstOffset: Int,
      take: Int,
      codesOnly: Boolean,
  ): Unit =
    val dict = dictionary.getOrElse(
      throw new IllegalArgumentException(s"$where: a dictionary-encoded page has no dictionary"),
    )
    val dictSize = dict.size
    val outCodes = out.ensureCodes()
    if pageAllPresent then
      dictCursor.decode(outCodes, dstOffset, take)
      validateCodes(outCodes, dstOffset, take, dictSize)
      if !out.allPresent then
        java.util.Arrays.fill(out.ensurePresent(), dstOffset, dstOffset + take, true)
    else
      val lv = ensureScratchLevels(take)
      defCursor.decode(lv, 0, take)
      var nonNull = 0
      var i = 0
      while i < take do
        if lv(i) == 1 then nonNull += 1
        i += 1
      if nonNull == take then
        dictCursor.decode(outCodes, dstOffset, take)
        validateCodes(outCodes, dstOffset, take, dictSize)
        if !out.allPresent then
          java.util.Arrays.fill(out.ensurePresent(), dstOffset, dstOffset + take, true)
      else
        if out.allPresent then
          val pres = out.ensurePresent()
          if dstOffset > 0 then java.util.Arrays.fill(pres, 0, dstOffset, true)
          out.allPresent = false
        val pres = out.present
        val sc = ensureScratchCodes(nonNull)
        if nonNull > 0 then
          dictCursor.decode(sc, 0, nonNull)
          validateCodes(sc, 0, nonNull, dictSize)
        var slot = 0
        var r = 0
        while r < take do
          val at = dstOffset + r
          if lv(r) == 1 then
            pres(at) = true
            outCodes(at) = sc(slot)
            slot += 1
          else
            pres(at) = false
            outCodes(at) = 0
          r += 1
    if codesOnly then
      out.dictionary = dictionary
      out.codesOnly = true
    else out.expandDictionary(dict, outCodes, dstOffset, take, out.allPresent)

  private def validateCodes(codes: Array[Int], from: Int, count: Int, size: Int): Unit =
    // The sign bit of `outside` is set when any code is negative or past the last entry.
    val last = size - 1
    val end = from + count
    var outside = 0
    var at = from
    while at < end do
      val c = codes(at)
      outside |= c | (last - c)
      at += 1
    if outside < 0 then failOutside(codes, from, end, size)

  private def failOutside(codes: Array[Int], from: Int, end: Int, size: Int): Unit =
    var i = from
    while i < end do
      val c = codes(i)
      if java.lang.Integer.compareUnsigned(c, size) >= 0 then
        throw new IllegalArgumentException(
          s"$where: dictionary index $c is outside the $size-entry dictionary",
        )
      i += 1

  private def decodePlainSlice(out: ReusableChunk, dstOffset: Int, take: Int): Unit =
    if pageAllPresent then
      if !out.allPresent then
        java.util.Arrays.fill(out.ensurePresent(), dstOffset, dstOffset + take, true)
      decodePlainDense(out, dstOffset, take)
    else
      val lv = ensureScratchLevels(take)
      defCursor.decode(lv, 0, take)
      var nonNull = 0
      var i = 0
      while i < take do
        if lv(i) == 1 then nonNull += 1
        i += 1
      if nonNull == take then
        if !out.allPresent then
          java.util.Arrays.fill(out.ensurePresent(), dstOffset, dstOffset + take, true)
        decodePlainDense(out, dstOffset, take)
      else
        if out.allPresent then
          val pres = out.ensurePresent()
          if dstOffset > 0 then java.util.Arrays.fill(pres, 0, dstOffset, true)
          out.allPresent = false
        needPlain(nonNull)
        decodePlainNullable(out, dstOffset, take, lv)

  /** Where each `LIKE` text was last found in this page; see [[ReusableChunk.likeKeep]]. */
  private var likeHits = Array.emptyIntArray

  private def decodePlainDense(out: ReusableChunk, dstOffset: Int, take: Int): Unit =
    needPlain(take)
    val p = plainPos
    val end = dstOffset + take
    (leaf.physical, field.kind) match
      case (ParquetFormat.TypeInt32, ColumnKind.Int32 | ColumnKind.Date) =>
        val arr = out.ensureInts()
        var at = dstOffset
        var pos = p
        while at < end do
          arr(at) = Rle.IntView.get(page, pos): Int
          at += 1
          pos += 4
        plainPos = pos
      case (ParquetFormat.TypeInt32, ColumnKind.Decimal(prec, _)) =>
        val arr = out.ensureLongs()
        if dstOffset == 0 then out.decimalValidated = prec >= 10
        else out.decimalValidated = out.decimalValidated && prec >= 10
        var at = dstOffset
        var pos = p
        while at < end do
          arr(at) = (Rle.IntView.get(page, pos): Int).toLong
          at += 1
          pos += 4
        plainPos = pos
      case (ParquetFormat.TypeInt64, ColumnKind.Int64 | ColumnKind.Decimal(_, _)) =>
        val arr = out.ensureLongs()
        out.decimalValidated = false
        val _ = java.nio.ByteBuffer
          .wrap(page, p, take * 8)
          .order(java.nio.ByteOrder.LITTLE_ENDIAN)
          .asLongBuffer()
          .get(arr, dstOffset, take)
        plainPos = p + take * 8
      case (ParquetFormat.TypeInt64, ColumnKind.Timestamp) =>
        val arr = out.ensureLongs()
        val millis = leaf.timestampMillis
        val cur = Cursor(page, p)
        var at = dstOffset
        while at < end do
          val raw = cur.littleEndian(8)
          arr(at) = if millis then scaleMillis(raw) else raw
          at += 1
        plainPos = cur.position
      case (ParquetFormat.TypeDouble, ColumnKind.Float64) =>
        val arr = out.ensureDoubles()
        val _ = java.nio.ByteBuffer
          .wrap(page, p, take * 8)
          .order(java.nio.ByteOrder.LITTLE_ENDIAN)
          .asDoubleBuffer()
          .get(arr, dstOffset, take)
        plainPos = p + take * 8
      case (ParquetFormat.TypeFloat, ColumnKind.Float32) =>
        val arr = out.ensureFloats()
        val _ = java.nio.ByteBuffer
          .wrap(page, p, take * 4)
          .order(java.nio.ByteOrder.LITTLE_ENDIAN)
          .asFloatBuffer()
          .get(arr, dstOffset, take)
        plainPos = p + take * 4
      case (ParquetFormat.TypeBoolean, ColumnKind.Bool) =>
        val arr = out.ensureBools()
        System.arraycopy(plainBools, plainBoolSlot, arr, dstOffset, take)
        plainBoolSlot += take
      case (ParquetFormat.TypeByteArray, ColumnKind.Utf8) if take == out.length =>
        plainPos =
          out.readTexts(page, math.min(ready, searched), p, Array.emptyIntArray, likeHits, where)
      case (ParquetFormat.TypeByteArray, ColumnKind.Utf8) =>
        val arr = out.ensureStrings()
        val cur = Cursor(page, p)
        var at = dstOffset
        while at < end do
          val len = cur.littleEndian(4).toInt
          arr(at) = new String(cur.bytes, cur.position, len, StandardCharsets.UTF_8)
          cur.advance(len)
          at += 1
        plainPos = cur.position
      case (ParquetFormat.TypeByteArray, ColumnKind.Binary) =>
        val arr = out.ensureBinaries()
        val cur = Cursor(page, p)
        var at = dstOffset
        while at < end do
          val len = cur.littleEndian(4).toInt
          val bs = java.util.Arrays.copyOfRange(cur.bytes, cur.position, cur.position + len)
          cur.advance(len)
          arr(at) = BinaryBytes.ofStored(bs)
          at += 1
        plainPos = cur.position
      case (ParquetFormat.TypeFixed, ColumnKind.Uuid) =>
        out.ensureUuids()
        val byteLen = leaf.typeLength.getOrElse(
          throw new IllegalArgumentException(s"$where: a FIXED leaf without a type length"),
        )
        val cur = Cursor(page, p)
        var at = dstOffset
        while at < end do
          val bs = PlainCodecs.readFixedBytes(cur, byteLen)
          out.msbs(at) = bigEndian8(bs, 0)
          out.lssbs(at) = bigEndian8(bs, 8)
          at += 1
        plainPos = cur.position
      case (
            ParquetFormat.TypeFixed,
            ColumnKind.Int64 | ColumnKind.Decimal(_, _) | ColumnKind.Timestamp,
          ) =>
        val byteLen = leaf.typeLength.getOrElse(
          throw new IllegalArgumentException(s"$where: a FIXED leaf without a type length"),
        )
        val arr = out.ensureLongs()
        out.decimalValidated = false
        val millis = field.kind == ColumnKind.Timestamp && leaf.timestampMillis
        val cur = Cursor(page, p)
        var at = dstOffset
        while at < end do
          val raw = PlainCodecs.readFixedLong(cur, byteLen)
          arr(at) = if millis then scaleMillis(raw) else raw
          at += 1
        plainPos = cur.position
      case _ =>
        throw new IllegalArgumentException(
          s"$where: unsupported PLAIN physical ${leaf.physical} for ${field.kind}",
        )

  private def decodePlainNullable(
      out: ReusableChunk,
      dstOffset: Int,
      take: Int,
      lv: Array[Int],
  ): Unit =
    val pres = out.present
    val cur = Cursor(page, plainPos)
    (leaf.physical, field.kind) match
      case (ParquetFormat.TypeInt32, ColumnKind.Int32 | ColumnKind.Date) =>
        val arr = out.ensureInts()
        var r = 0
        while r < take do
          val at = dstOffset + r
          if lv(r) == 1 then
            pres(at) = true
            arr(at) = cur.littleEndian(4).toInt
          else
            pres(at) = false
            arr(at) = 0
          r += 1
        plainPos = cur.position
      case (ParquetFormat.TypeInt32, ColumnKind.Decimal(prec, _)) =>
        val arr = out.ensureLongs()
        if dstOffset == 0 then out.decimalValidated = prec >= 10
        else out.decimalValidated = out.decimalValidated && prec >= 10
        var r = 0
        while r < take do
          val at = dstOffset + r
          if lv(r) == 1 then
            pres(at) = true
            arr(at) = cur.littleEndian(4).toInt.toLong
          else
            pres(at) = false
            arr(at) = 0L
          r += 1
        plainPos = cur.position
      case (
            ParquetFormat.TypeInt64,
            ColumnKind.Int64 | ColumnKind.Decimal(_, _) | ColumnKind.Timestamp,
          ) =>
        val arr = out.ensureLongs()
        out.decimalValidated = false
        val millis = field.kind == ColumnKind.Timestamp && leaf.timestampMillis
        var r = 0
        while r < take do
          val at = dstOffset + r
          if lv(r) == 1 then
            pres(at) = true
            val raw = cur.littleEndian(8)
            arr(at) = if millis then scaleMillis(raw) else raw
          else
            pres(at) = false
            arr(at) = 0L
          r += 1
        plainPos = cur.position
      case (ParquetFormat.TypeDouble, ColumnKind.Float64) =>
        val arr = out.ensureDoubles()
        var r = 0
        while r < take do
          val at = dstOffset + r
          if lv(r) == 1 then
            pres(at) = true
            arr(at) = java.lang.Double.longBitsToDouble(cur.littleEndian(8))
          else
            pres(at) = false
            arr(at) = 0.0
          r += 1
        plainPos = cur.position
      case (ParquetFormat.TypeFloat, ColumnKind.Float32) =>
        val arr = out.ensureFloats()
        var r = 0
        while r < take do
          val at = dstOffset + r
          if lv(r) == 1 then
            pres(at) = true
            arr(at) = java.lang.Float.intBitsToFloat(cur.littleEndian(4).toInt)
          else
            pres(at) = false
            arr(at) = 0.0f
          r += 1
        plainPos = cur.position
      case (ParquetFormat.TypeBoolean, ColumnKind.Bool) =>
        val arr = out.ensureBools()
        var r = 0
        while r < take do
          val at = dstOffset + r
          if lv(r) == 1 then
            pres(at) = true
            arr(at) = plainBools(plainBoolSlot)
            plainBoolSlot += 1
          else
            pres(at) = false
            arr(at) = false
          r += 1
      case (ParquetFormat.TypeByteArray, ColumnKind.Utf8) if take == out.length =>
        var r = 0
        while r < take do
          pres(r) = lv(r) == 1
          r += 1
        plainPos =
          out.readTexts(page, math.min(ready, searched), cur.position, lv, likeHits, where)
      case (ParquetFormat.TypeByteArray, ColumnKind.Utf8) =>
        val arr = out.ensureStrings()
        var r = 0
        while r < take do
          val at = dstOffset + r
          if lv(r) == 1 then
            pres(at) = true
            val len = cur.littleEndian(4).toInt
            arr(at) = new String(cur.bytes, cur.position, len, StandardCharsets.UTF_8)
            cur.advance(len)
          else
            pres(at) = false
            arr(at) = ""
          r += 1
        plainPos = cur.position
      case (ParquetFormat.TypeByteArray, ColumnKind.Binary) =>
        val arr = out.ensureBinaries()
        var r = 0
        while r < take do
          val at = dstOffset + r
          if lv(r) == 1 then
            pres(at) = true
            val len = cur.littleEndian(4).toInt
            val bs = java.util.Arrays.copyOfRange(cur.bytes, cur.position, cur.position + len)
            cur.advance(len)
            arr(at) = BinaryBytes.ofStored(bs)
          else
            pres(at) = false
            arr(at) = BinaryBytes.empty
          r += 1
        plainPos = cur.position
      case (ParquetFormat.TypeFixed, ColumnKind.Uuid) =>
        out.ensureUuids()
        val byteLen = leaf.typeLength.getOrElse(
          throw new IllegalArgumentException(s"$where: a FIXED leaf without a type length"),
        )
        var r = 0
        while r < take do
          val at = dstOffset + r
          if lv(r) == 1 then
            pres(at) = true
            val bs = PlainCodecs.readFixedBytes(cur, byteLen)
            out.msbs(at) = bigEndian8(bs, 0)
            out.lssbs(at) = bigEndian8(bs, 8)
          else
            pres(at) = false
            out.msbs(at) = 0L
            out.lssbs(at) = 0L
          r += 1
        plainPos = cur.position
      case (
            ParquetFormat.TypeFixed,
            ColumnKind.Int64 | ColumnKind.Decimal(_, _) | ColumnKind.Timestamp,
          ) =>
        val byteLen = leaf.typeLength.getOrElse(
          throw new IllegalArgumentException(s"$where: a FIXED leaf without a type length"),
        )
        val arr = out.ensureLongs()
        out.decimalValidated = false
        val millis = field.kind == ColumnKind.Timestamp && leaf.timestampMillis
        var r = 0
        while r < take do
          val at = dstOffset + r
          if lv(r) == 1 then
            pres(at) = true
            val raw = PlainCodecs.readFixedLong(cur, byteLen)
            arr(at) = if millis then scaleMillis(raw) else raw
          else
            pres(at) = false
            arr(at) = 0L
          r += 1
        plainPos = cur.position
      case _ =>
        throw new IllegalArgumentException(
          s"$where: unsupported PLAIN physical ${leaf.physical} for ${field.kind}",
        )

  /**
   * Advances `count` rows and appends only `sel(0 until selCount)` directly into `target`. When
   * `selCount == 0`, skips unread pages without decompressing.
   */
  def decodeSelected(
      count: Int,
      sel: Array[Int],
      selCount: Int,
      target: ColumnBuffer,
      scratch: ReusableChunk,
  ): Unit =
    if selCount == 0 then skip(count)
    else
      if pageRemaining == 0 then loadNextPage()
      if count <= pageRemaining && pageAllPresent && pageEncoding == ParquetFormat.Plain &&
        fixedWidth > 0 && field.kind != ColumnKind.Uuid
      then
        decodePlainFixedSelected(count, sel, selCount, target)
        pageRow += count
      else if count <= pageRemaining && pageAllPresent && pageEncoding == ParquetFormat.Plain &&
        leaf.physical == ParquetFormat.TypeByteArray
      then
        decodePlainByteArraySelected(count, sel, selCount, target)
        pageRow += count
      else if count <= pageRemaining && pageAllPresent && isDictPage &&
        decodeDictSelected(count, sel, selCount, target)
      then pageRow += count
      else
        decodeChunk(count, scratch, codesOnlyIfDict = true)
        scratch.appendSelectedTo(target, sel, selCount)

  private def decodePlainByteArraySelected(
      count: Int,
      sel: Array[Int],
      selCount: Int,
      target: ColumnBuffer,
  ): Unit =
    needPlain(count)
    var p = plainPos
    var row = 0
    var si = 0
    target match
      case typed: Utf8Buffer =>
        while row < count do
          val next = nextText(p)
          if si < selCount && row == sel(si) then
            typed.add(new String(page, p + 4, next - p - 4, StandardCharsets.UTF_8))
            si += 1
          p = next
          row += 1
      case typed: BinaryBuffer =>
        while row < count do
          val next = nextText(p)
          if si < selCount && row == sel(si) then
            typed.add(BinaryBytes.ofStored(java.util.Arrays.copyOfRange(page, p + 4, next)))
            si += 1
          p = next
          row += 1
      case _ =>
        throw new IllegalArgumentException(
          s"$where: unexpected byte-array selected decode for ${field.kind}",
        )
    plainPos = p

  private def decodeDictSelected(
      count: Int,
      sel: Array[Int],
      selCount: Int,
      target: ColumnBuffer,
  ): Boolean =
    val dict = dictionary.getOrElse(
      throw new IllegalArgumentException(s"$where: a dictionary-encoded page has no dictionary"),
    )
    val dictSize = dict.size
    val sc = ensureScratchCodes(count)
    if sparse(count, selCount) then dictCursor.decodeAt(sc, sel, selCount, count)
    else dictCursor.decode(sc, 0, count)
    (dict, target) match
      case (Dictionary.Ints(values, _), typed: IntValueBuffer) =>
        var i = 0
        while i < selCount do
          val c = sc(sel(i))
          if java.lang.Integer.compareUnsigned(c, dictSize) >= 0 then
            throw new IllegalArgumentException(
              s"$where: dictionary index $c is outside the $dictSize-entry dictionary",
            )
          typed.add(values(c).toInt)
          i += 1
        true
      case (Dictionary.Ints(values, valid), typed: DecimalBuffer) =>
        var i = 0
        while i < selCount do
          val c = sc(sel(i))
          if java.lang.Integer.compareUnsigned(c, dictSize) >= 0 then
            throw new IllegalArgumentException(
              s"$where: dictionary index $c is outside the $dictSize-entry dictionary",
            )
          val v = values(c)
          if valid then typed.addValidated(v) else typed.add(v)
          i += 1
        true
      case (Dictionary.Ints(values, _), typed: LongValueBuffer) =>
        val millis = field.kind == ColumnKind.Timestamp && leaf.timestampMillis
        var i = 0
        while i < selCount do
          val c = sc(sel(i))
          if java.lang.Integer.compareUnsigned(c, dictSize) >= 0 then
            throw new IllegalArgumentException(
              s"$where: dictionary index $c is outside the $dictSize-entry dictionary",
            )
          val raw = values(c)
          typed.add(if millis then scaleMillis(raw) else raw)
          i += 1
        true
      case (Dictionary.Doubles(values), typed: Float64Buffer) =>
        var i = 0
        while i < selCount do
          val c = sc(sel(i))
          if java.lang.Integer.compareUnsigned(c, dictSize) >= 0 then
            throw new IllegalArgumentException(
              s"$where: dictionary index $c is outside the $dictSize-entry dictionary",
            )
          typed.add(values(c))
          i += 1
        true
      case (Dictionary.Floats(values), typed: Float32Buffer) =>
        var i = 0
        while i < selCount do
          val c = sc(sel(i))
          if java.lang.Integer.compareUnsigned(c, dictSize) >= 0 then
            throw new IllegalArgumentException(
              s"$where: dictionary index $c is outside the $dictSize-entry dictionary",
            )
          typed.add(values(c))
          i += 1
        true
      case (Dictionary.Strings(entries), typed: Utf8Buffer) =>
        val values = entries.all
        var i = 0
        while i < selCount do
          val c = sc(sel(i))
          if java.lang.Integer.compareUnsigned(c, dictSize) >= 0 then
            throw new IllegalArgumentException(
              s"$where: dictionary index $c is outside the $dictSize-entry dictionary",
            )
          typed.addFromDictionary(values, c)
          i += 1
        true
      case (Dictionary.Texts(values), typed: Utf8Buffer) =>
        var i = 0
        while i < selCount do
          val c = sc(sel(i))
          if java.lang.Integer.compareUnsigned(c, dictSize) >= 0 then
            throw new IllegalArgumentException(
              s"$where: dictionary index $c is outside the $dictSize-entry dictionary",
            )
          typed.add(new String(values(c), StandardCharsets.UTF_8))
          i += 1
        true
      case (Dictionary.Texts(values), typed: BinaryBuffer) =>
        var i = 0
        while i < selCount do
          val c = sc(sel(i))
          if java.lang.Integer.compareUnsigned(c, dictSize) >= 0 then
            throw new IllegalArgumentException(
              s"$where: dictionary index $c is outside the $dictSize-entry dictionary",
            )
          typed.add(BinaryBytes(values(c)))
          i += 1
        true
      case (Dictionary.Uuids(ms, ls), typed: UuidBuffer) =>
        var i = 0
        while i < selCount do
          val c = sc(sel(i))
          if java.lang.Integer.compareUnsigned(c, dictSize) >= 0 then
            throw new IllegalArgumentException(
              s"$where: dictionary index $c is outside the $dictSize-entry dictionary",
            )
          typed.add(ms(c), ls(c))
          i += 1
        true
      case _ =>
        throw new IllegalArgumentException(
          s"$where: unexpected dictionary selected decode for ${field.kind}",
        )

  private def fixedWidth: Int = leaf.physical match
    case ParquetFormat.TypeInt32 | ParquetFormat.TypeFloat => 4
    case ParquetFormat.TypeInt64 | ParquetFormat.TypeDouble => 8
    case ParquetFormat.TypeFixed => leaf.typeLength.getOrElse(0)
    case _ => 0

  private def decodePlainFixedSelected(
      count: Int,
      sel: Array[Int],
      selCount: Int,
      target: ColumnBuffer,
  ): Unit =
    needPlain(count)
    val basePos = plainPos
    val w = fixedWidth
    (leaf.physical, target) match
      case (ParquetFormat.TypeInt32, typed: IntValueBuffer) =>
        var i = 0
        while i < selCount do
          val p = basePos + sel(i) * 4
          val v = Rle.IntView.get(page, p): Int
          typed.add(v)
          i += 1
      case (ParquetFormat.TypeInt32, typed: DecimalBuffer) =>
        val valid = field.kind match
          case ColumnKind.Decimal(prec, _) => prec >= 10
          case _ => false
        var i = 0
        while i < selCount do
          val p = basePos + sel(i) * 4
          val v = (Rle.IntView.get(page, p): Int).toLong
          if valid then typed.addValidated(v) else typed.add(v)
          i += 1
      case (ParquetFormat.TypeInt64, typed: LongValueBuffer) =>
        var i = 0
        while i < selCount do
          val p = basePos + sel(i) * 8
          val v = Rle.LongView.get(page, p): Long
          typed.add(v)
          i += 1
      case (ParquetFormat.TypeDouble, typed: Float64Buffer) =>
        var i = 0
        while i < selCount do
          val p = basePos + sel(i) * 8
          val bits = Rle.LongView.get(page, p): Long
          typed.add(java.lang.Double.longBitsToDouble(bits))
          i += 1
      case (ParquetFormat.TypeFloat, typed: Float32Buffer) =>
        var i = 0
        while i < selCount do
          val p = basePos + sel(i) * 4
          val bits = Rle.IntView.get(page, p): Int
          typed.add(java.lang.Float.intBitsToFloat(bits))
          i += 1
      case (ParquetFormat.TypeFixed, typed: LongValueBuffer) =>
        var i = 0
        while i < selCount do
          val cur = Cursor(page, basePos + sel(i) * w)
          typed.add(PlainCodecs.readFixedLong(cur, w))
          i += 1
      case _ =>
        throw new IllegalArgumentException(
          s"$where: unexpected fixed-width selected decode for ${field.kind}",
        )
    plainPos = basePos + count * w

  private def scaleMillis(value: Long): Long =
    if value > Long.MaxValue / 1000L || value < Long.MinValue / 1000L then
      throw new IllegalArgumentException(
        s"column '${field.name}' is a TIMESTAMP of $value millis, whose x1000 leaves the micros range",
      )
    else value * 1000L

  private def bigEndian8(bytes: Array[Byte], from: Int): Long =
    var acc = 0L
    var i = 0
    while i < 8 do
      acc = (acc << 8) | (bytes(from + i).toLong & 0xffL)
      i += 1
    acc
end ParquetColumnCursor
