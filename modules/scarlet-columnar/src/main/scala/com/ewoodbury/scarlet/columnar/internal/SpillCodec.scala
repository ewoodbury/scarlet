package com.ewoodbury.scarlet.columnar.internal

import java.nio.channels.FileChannel
import java.nio.file.{Files, Path, StandardOpenOption}
import java.nio.{ByteBuffer, ByteOrder}
import java.util.Arrays
import java.util.zip.CRC32

import scala.annotation.nowarn

import com.ewoodbury.scarlet.core.internal.{
  DecimalRules,
  HeapArrays,
  MemoryScope,
  Reservation,
  Texts,
}
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

private[columnar] object SpillCodec:

  private final case class BatchSpan(offset: Long, length: Long, rows: Int, crc: Int)

  /** Bytes of the one shared write buffer each spill store reserves for a write. */
  private[columnar] val ScratchBytes: Int = 64 * 1024

  /** Bytes of file state that each writer reserves for a write. */
  private[columnar] val FileOverheadBytes: Int = 256

  def writeChannel(
      channel: FileChannel,
      tags: Vector[Int],
      scratch: Scratch,
  )(emit: SpillBatchWriter => Unit): Unit =
    val writer = begin(channel, tags, scratch)
    try
      emit(writer)
      writer.finish()
    finally writer.close()

  def begin(channel: FileChannel, tags: Vector[Int], scratch: Scratch): Writer =
    new Writer(channel, tags, scratch)

  /**
   * One write buffer for every file that one spill store opens. All writers use it in turn, so
   * numbers are serialized through one array rather than one array for each column or file. The
   * buffer and the writer's fixed file share are reserved for the duration of one write, so an
   * idle, failed or cancelled store leaves nothing reserved.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private[columnar] final class Scratch:
    private var bytes: Array[Byte] = Array.emptyByteArray
    private val lock = new Object

    def use[A](fileShare: Long)(body: Array[Byte] => A): A = lock.synchronized {
      val held = new Reservation(MemoryScope.current)
      try
        try held.add(HeapArrays.bytes(ScratchBytes, 1) + fileShare)
        catch case _: com.ewoodbury.scarlet.core.MemoryLimitExceededException => ()
        if bytes.isEmpty then bytes = new Array[Byte](ScratchBytes)
        body(bytes)
      finally held.close()
    }

  def read(location: Path): Vector[ColumnBatch] =
    val iterator = batches(location)
    try iterator.toVector
    finally iterator.close()

  @nowarn("id=E235") // Must close the channel even on OOM before rethrowing.
  def batches(
      location: Path,
      written: Option[Vector[Int]] = None,
  ): Iterator[ColumnBatch] & AutoCloseable =
    require(Files.isRegularFile(location), s"spill file is missing: $location")
    val channel = FileChannel.open(location, StandardOpenOption.READ)
    try open(channel, written)
    catch
      case thrown: Throwable =>
        channel.close()
        throw thrown

  /** The header has no checksum, so the reader passes the column tags that were `written`. */
  private def open(channel: FileChannel, written: Option[Vector[Int]]): BatchIterator =
    val size = channel.size()
    val prefix = readFully(channel, 0L, SpillLayout.headerSize(0))
    val columnCount = columnCountOf(prefix)
    val headerSize = SpillLayout.headerSize(columnCount)
    val header =
      if (columnCount == 0) then prefix
      else concat(prefix, readFully(channel, prefix.length.toLong, headerSize - prefix.length))
    val parsed = parseHeader(header)
    require(
      written.forall(_ == parsed.tags),
      "the columns of a spill file are not those that were written",
    )
    val crcAt = parsed.footerOffset + parsed.footerLength.toLong
    require(crcAt >= parsed.footerOffset, "spill footer range overflows")
    require(crcAt + 4L == size, "spill file length does not match the footer")
    val footer = readFully(channel, parsed.footerOffset, parsed.footerLength)
    val stored = readFully(channel, crcAt, 4)
    verifyFooter(footer, stored)
    val spans = readSpans(footer, parsed, headerSize)
    new BatchIterator(channel, parsed.tags, spans)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private final class Sink(channel: FileChannel, crc: CRC32, buffer: Array[Byte]):

    def writeBatch(batch: ColumnBatch, tags: Vector[Int]): Long =
      batch.columns.zip(tags).foldLeft(0L) { case (written, (column, tag)) =>
        written + writeColumn(column, tag)
      }

    private def writeColumn(column: Column, tag: Int): Long =
      column match
        case int32: Int32Column =>
          if (int32.absence.isDefined) then
            throw new IllegalArgumentException("an absent column cannot be spilled")
          writeValidity(int32.validity, int32.length) +
            writeInts(int32.values, int32.length)
        case int64: Int64Column if tag == SpillLayout.Int64AbsentTag =>
          writeValidity(int64.validity, int64.length) +
            writeLongs(int64.values, int64.length) +
            writeAbsence(int64)
        case int64: Int64Column =>
          if (int64.absence.isDefined) then
            throw new IllegalArgumentException(
              "an absent long column cannot be spilled through a stream",
            )
          writeValidity(int64.validity, int64.length) +
            writeLongs(int64.values, int64.length)
        case text: DictUtf8Column if tag == SpillLayout.PackedTextTag =>
          // A batch split off a larger one still names the texts of all of it.
          val own = SpillTexts.used(text)
          writeValidity(text.validity, text.length) +
            writeTexts(own.texts) +
            writeInts(own.codes, text.length)
        case text: DictUtf8Column =>
          val utf8 = text.fitted(text.length)
          writeValidity(utf8.validity, utf8.length) +
            writeDictionary(utf8.dictionary) +
            writeInts(utf8.codes, utf8.length)
        case float64: Float64Column =>
          writeValidity(float64.validity, float64.length) +
            writeDoubles(float64.values, float64.length)
        case float32: Float32Column =>
          writeValidity(float32.validity, float32.length) +
            writeFloats(float32.values, float32.length)
        case bools: BoolColumn =>
          writeValidity(bools.validity, bools.length) +
            writeBytes(bools.values, bools.length)
        case decimal: DecimalColumn =>
          writeValidity(decimal.validity, decimal.length) +
            writeDecimals(decimal)
        case date: DateColumn =>
          writeValidity(date.validity, date.length) +
            writeInts(date.values, date.length)
        case stamps: TimestampColumn =>
          writeValidity(stamps.validity, stamps.length) +
            writeLongs(stamps.values, stamps.length)
        case times: TimeColumn =>
          writeValidity(times.validity, times.length) +
            writeLongs(times.values, times.length)
        case binary: BinaryColumn =>
          writeValidity(binary.validity, binary.length) +
            writeInts(binary.offsets, binary.length + 1) +
            writeBytes(binary.bytes, binary.offsets(binary.length))
        case uuid: UuidColumn =>
          writeValidity(uuid.validity, uuid.length) +
            writeLongs(uuid.msbs, uuid.length) +
            writeLongs(uuid.lssbs, uuid.length)
        case nested: NestedColumn =>
          writeValidity(nested.validity, nested.length) +
            writeNested(nested)

    /**
     * A batch split off a larger one shares its elements, so only those of its own rows go out.
     */
    private def writeNested(nested: NestedColumn): Long =
      def number(value: Int): Long = writeInt(value, checksum = true)
      def children(first: Int, count: Int): Long =
        nested.children.foldLeft(0L) { (written, child) =>
          val own =
            if first == 0 && child.length == count then child
            else ColumnBatches.childSlice(child, first, count)
          val tag = own.logicalType match
            case LogicalType.Utf8Dict => SpillLayout.PackedTextTag
            case other => SpillLayout.tag(other)
          written + number(tag) + writeColumn(own, tag)
        }
      def repeated(form: Int): Long =
        val first = nested.offsets(0)
        val offsets = Array.tabulate(nested.length + 1)(row => nested.offsets(row) - first)
        number(form) + writeInts(offsets, offsets.length) +
          children(first, offsets(nested.length))
      nested.kind match
        case ColumnKind.Struct(fields) =>
          number(0) + writeDictionary(fields.map(_.name).toArray) +
            children(0, nested.length)
        case ColumnKind.List(_) => repeated(1)
        case ColumnKind.Map(_, _) => repeated(2)

    /**
     * One long per row. A kind of more than 18 digits first says whether the high halves follow.
     */
    private def writeDecimals(decimal: DecimalColumn): Long =
      val form =
        if decimal.precision <= DecimalRules.MaxPrecision then 0L
        else writeInt(if decimal.isWide then 1 else 0, checksum = true)
      val high =
        if decimal.isWide then writeLongs(decimal.highs, decimal.length) else 0L
      form + high + writeLongs(decimal.lows, decimal.length)

    private def writeTexts(texts: Texts): Long =
      if !texts.encoded then
        writeInt(0, checksum = true) +
          writeDictionary(texts.all)
      else
        val (bytes, starts) = texts.stored
        writeInt(if texts.ascii then 2 else 1, checksum = true) +
          writeInt(texts.length, checksum = true) +
          writeInts(starts, texts.length + 1) +
          writeBytes(bytes, starts(texts.length))

    /**
     * Count, then each entry's UTF-16 code-unit count and code units. UTF-16 is lossless for every
     * JVM string, including an unpaired surrogate, which UTF-8 would replace. Codes are written by
     * the caller.
     */
    private def writeDictionary(dictionary: Array[String]): Long =
      val counted = writeInt(dictionary.length, checksum = true)
      dictionary.foldLeft(counted) { (written, entry) =>
        written +
          writeInt(entry.length, checksum = true) +
          writeChars(entry)
      }

    private def writeChars(text: String): Long =
      val per = buffer.length / 2
      var written = 0L
      var from = 0
      while from < text.length do
        val take = math.min(per, text.length - from)
        val view = ByteBuffer.wrap(buffer, 0, take * 2).order(ByteOrder.LITTLE_ENDIAN)
        var index = 0
        while index < take do
          view.putChar(text.charAt(from + index))
          index += 1
        written += writeSlice(channel, crc, buffer, 0, take * 2, checksum = true)
        from += take
      written

    private def writeValidity(validity: Validity, length: Int): Long =
      val count = (length + 63) >>> 6
      var written = writeInt(count, checksum = true)
      val per = buffer.length / 8
      val tail = length & 63
      var from = 0
      while from < count do
        val take = math.min(per, count - from)
        val view = ByteBuffer.wrap(buffer, 0, take * 8).order(ByteOrder.LITTLE_ENDIAN)
        var index = 0
        while index < take do
          val at = from + index
          var word = if at < validity.words.length then validity.words(at) else 0L
          if at == count - 1 && tail != 0 then word = word & ((1L << tail) - 1L)
          view.putLong(word)
          index += 1
        written += writeSlice(channel, crc, buffer, 0, take * 8, checksum = true)
        from += take
      written

    private def writeInt(value: Int, checksum: Boolean): Long =
      buffer(0) = (value & 0xff).toByte
      buffer(1) = ((value >>> 8) & 0xff).toByte
      buffer(2) = ((value >>> 16) & 0xff).toByte
      buffer(3) = ((value >>> 24) & 0xff).toByte
      writeSlice(channel, crc, buffer, 0, 4, checksum)

    private def writeInts(values: Array[Int], length: Int): Long =
      val per = buffer.length / 4
      var from = 0
      var written = 0L
      while from < length do
        val take = math.min(per, length - from)
        val view = ByteBuffer.wrap(buffer, 0, take * 4).order(ByteOrder.LITTLE_ENDIAN)
        val _ = view.asIntBuffer().put(values, from, take)
        written += writeSlice(channel, crc, buffer, 0, take * 4, checksum = true)
        from += take
      written

    private def writeLongs(values: Array[Long], length: Int): Long =
      val per = buffer.length / 8
      var from = 0
      var written = 0L
      while from < length do
        val take = math.min(per, length - from)
        val view = ByteBuffer.wrap(buffer, 0, take * 8).order(ByteOrder.LITTLE_ENDIAN)
        val _ = view.asLongBuffer().put(values, from, take)
        written += writeSlice(channel, crc, buffer, 0, take * 8, checksum = true)
        from += take
      written

    private def writeDoubles(values: Array[Double], length: Int): Long =
      val per = buffer.length / 8
      var from = 0
      var written = 0L
      while from < length do
        val take = math.min(per, length - from)
        val view = ByteBuffer.wrap(buffer, 0, take * 8).order(ByteOrder.LITTLE_ENDIAN)
        val _ = view.asDoubleBuffer().put(values, from, take)
        written += writeSlice(channel, crc, buffer, 0, take * 8, checksum = true)
        from += take
      written

    private def writeFloats(values: Array[Float], length: Int): Long =
      val per = buffer.length / 4
      var from = 0
      var written = 0L
      while from < length do
        val take = math.min(per, length - from)
        val view = ByteBuffer.wrap(buffer, 0, take * 4).order(ByteOrder.LITTLE_ENDIAN)
        val _ = view.asFloatBuffer().put(values, from, take)
        written += writeSlice(channel, crc, buffer, 0, take * 4, checksum = true)
        from += take
      written

    private def writeBytes(values: Array[Byte], length: Int): Long =
      writeSlice(channel, crc, values, 0, length, checksum = true)

    private def writeAbsence(column: Int64Column): Long =
      column.absence match
        case Some(bits) => writeValidity(bits, column.length)
        case None =>
          val count = (column.length + 63) >>> 6
          var written = writeInt(count, checksum = true)
          val per = buffer.length / 8
          var left = count
          while left > 0 do
            val take = math.min(per, left)
            java.util.Arrays.fill(buffer, 0, take * 8, 0.toByte)
            written += writeSlice(channel, crc, buffer, 0, take * 8, checksum = true)
            left -= take
          written

  private def headerBytes(
      tags: Vector[Int],
      batchCount: Int,
      footerOffset: Long,
      footerLength: Int,
  ): Array[Byte] =
    val buffer =
      ByteBuffer.allocate(SpillLayout.headerSize(tags.length)).order(ByteOrder.LITTLE_ENDIAN)
    buffer.put(SpillLayout.magic)
    buffer.putInt(SpillLayout.Version)
    buffer.putInt(tags.length)
    tags.foreach(tag => buffer.putInt(tag))
    buffer.putInt(batchCount)
    buffer.putLong(footerOffset)
    buffer.putInt(footerLength)
    buffer.array()

  private def footerBytes(spans: Vector[BatchSpan]): Array[Byte] =
    val buffer = ByteBuffer
      .allocate(spans.length * SpillLayout.FooterEntryBytes)
      .order(ByteOrder.LITTLE_ENDIAN)
    spans.foreach { span =>
      buffer.putLong(span.offset)
      buffer.putLong(span.length)
      buffer.putInt(span.rows)
      buffer.putInt(span.crc)
    }
    buffer.array()

  private def patchHeader(
      channel: FileChannel,
      columnCount: Int,
      batchCount: Int,
      footerOffset: Long,
      footerLength: Int,
  ): Unit =
    val count = ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN)
    count.putInt(batchCount)
    count.flip()
    writeAt(channel, count, SpillLayout.batchCountField(columnCount).toLong)
    val buffer = ByteBuffer.allocate(12).order(ByteOrder.LITTLE_ENDIAN)
    buffer.putLong(footerOffset)
    buffer.putInt(footerLength)
    buffer.flip()
    writeAt(channel, buffer, SpillLayout.footerField(columnCount).toLong)

  private def intBytes(value: Int): Array[Byte] =
    val buffer = ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN)
    buffer.putInt(value)
    buffer.array()

  private def writeFully(
      channel: FileChannel,
      crc: CRC32,
      bytes: Array[Byte],
      checksum: Boolean,
  ): Long =
    writeSlice(channel, crc, bytes, 0, bytes.length, checksum)

  // FileChannel.write may return after a short write, so the loop drains the buffer.
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def writeSlice(
      channel: FileChannel,
      crc: CRC32,
      bytes: Array[Byte],
      offset: Int,
      length: Int,
      checksum: Boolean,
  ): Long =
    if checksum then crc.update(bytes, offset, length)
    val buffer = ByteBuffer.wrap(bytes, offset, length)
    var pending = buffer.hasRemaining
    while (pending) {
      channel.write(buffer)
      pending = buffer.hasRemaining
    }
    length.toLong

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def writeAt(channel: FileChannel, buffer: ByteBuffer, position: Long): Unit =
    var cursor = position
    var pending = buffer.hasRemaining
    while (pending) {
      val wrote = channel.write(buffer, cursor)
      cursor += wrote
      pending = buffer.hasRemaining
    }

  private def columnCountOf(prefix: Array[Byte]): Int =
    val header = ByteBuffer.wrap(prefix).order(ByteOrder.LITTLE_ENDIAN)
    val magic = new Array[Byte](SpillLayout.MagicText.length)
    header.get(magic)
    require(Arrays.equals(magic, SpillLayout.magic), "spill magic mismatch")
    val version = header.getInt
    require(SpillLayout.accepts(version), s"spill version $version is not supported")
    val columnCount = header.getInt
    require(columnCount >= 0, s"column count must be >= 0, got $columnCount")
    require(columnCount <= (Int.MaxValue - 32) / 4, "spill schema is too wide")
    columnCount

  private final case class ParsedHeader(
      version: Int,
      tags: Vector[Int],
      batchCount: Int,
      footerOffset: Long,
      footerLength: Int,
  ):
    def schema: Vector[LogicalType] = tags.map(tag => SpillLayout.logicalType(tag, version))

  private def parseHeader(bytes: Array[Byte]): ParsedHeader =
    val header = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN)
    val magic = new Array[Byte](SpillLayout.MagicText.length)
    header.get(magic)
    require(Arrays.equals(magic, SpillLayout.magic), "spill magic mismatch")
    val version = header.getInt
    require(SpillLayout.accepts(version), s"spill version $version is not supported")
    val columnCount = header.getInt
    require(columnCount >= 0, s"column count must be >= 0, got $columnCount")
    require(bytes.length >= SpillLayout.headerSize(columnCount), "truncated spill file")
    val tags = (0 until columnCount).iterator.map(_ => header.getInt).toVector
    tags.foreach(SpillLayout.check(_, version))
    val batchCount = header.getInt
    require(batchCount >= 0, s"batch count must be >= 0, got $batchCount")
    require(
      batchCount <= Int.MaxValue / SpillLayout.FooterEntryBytes,
      "spill batch count is too large",
    )
    val footerOffset = header.getLong
    val footerLength = header.getInt
    require(footerLength >= 0, s"spill footer length must be >= 0, got $footerLength")
    require(
      footerLength == batchCount * SpillLayout.FooterEntryBytes,
      "spill footer length does not match the batch count",
    )
    require(
      footerOffset >= SpillLayout.headerSize(columnCount).toLong,
      "spill footer starts inside the header",
    )
    ParsedHeader(version, tags, batchCount, footerOffset, footerLength)

  private def verifyFooter(footer: Array[Byte], storedBytes: Array[Byte]): Unit =
    val crc = new CRC32
    crc.update(footer)
    val stored = ByteBuffer.wrap(storedBytes).order(ByteOrder.LITTLE_ENDIAN).getInt
    if (crc.getValue.toInt != stored) then throw new IllegalStateException("spill CRC32 mismatch")

  private def readSpans(
      footer: Array[Byte],
      parsed: ParsedHeader,
      headerSize: Int,
  ): Vector[BatchSpan] =
    val cursor = new Cursor(footer)
    val spans = (0 until parsed.batchCount).iterator.map { _ =>
      BatchSpan(cursor.getLong, cursor.getLong, cursor.getInt, cursor.getInt)
    }.toVector
    require(cursor.remaining == 0, "spill footer length does not match the batch count")
    val packed = spans.foldLeft(headerSize.toLong) { (at, span) =>
      require(span.offset == at, "spill batches are not packed")
      require(span.length >= 0L, "spill batch length must be >= 0")
      require(span.length <= Int.MaxValue.toLong, "spill batch is too large")
      require(span.rows >= 0, "spill row count must be >= 0")
      val next = at + span.length
      require(next <= parsed.footerOffset, "spill batch runs into the footer")
      next
    }
    require(packed == parsed.footerOffset, "spill payload length does not match the footer")
    spans

  private def decode(bytes: Array[Byte], tags: Vector[Int], rows: Int): ColumnBatch =
    val cursor = new Cursor(bytes)
    val columns = tags.map(tag => readColumn(cursor, tag, rows))
    require(cursor.remaining == 0, "spill batch length does not match its columns")
    new ColumnBatch(columns.map(_.logicalType), columns, rows)

  private def concat(prefix: Array[Byte], rest: Array[Byte]): Array[Byte] =
    val all = new Array[Byte](prefix.length + rest.length)
    System.arraycopy(prefix, 0, all, 0, prefix.length)
    System.arraycopy(rest, 0, all, prefix.length, rest.length)
    all

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def readFully(channel: FileChannel, position: Long, length: Int): Array[Byte] =
    require(length >= 0, s"spill read length must be >= 0, got $length")
    val bytes = new Array[Byte](length)
    val buffer = ByteBuffer.wrap(bytes)
    var cursor = position
    var pending = buffer.hasRemaining
    while (pending) {
      val read = channel.read(buffer, cursor)
      require(read > 0, "truncated spill file")
      cursor += read
      pending = buffer.hasRemaining
    }
    bytes

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private[columnar] final class Writer(
      channel: FileChannel,
      val tags: Vector[Int],
      scratch: Scratch,
  ) extends SpillBatchWriter:

    locally {
      val header = headerBytes(tags, 0, 0L, 0)
      val ignored = new CRC32
      val _ = writeFully(channel, ignored, header, checksum = false)
    }

    private var schema = Option.empty[Vector[LogicalType]]
    private var spans = Vector.empty[BatchSpan]
    private var closed = false

    def write(batch: ColumnBatch): Unit =
      require(!closed, "spill writer is closed")
      val shared = schema.fold {
        batch.schema.sizeCompare(tags) == 0 &&
        tags.zip(batch.schema).forall(SpillLayout.holds(_, _))
      }(_ == batch.schema)
      require(shared, "spill batches must share a schema")
      schema = Some(batch.schema.toVector)
      val crc = new CRC32
      val offset = channel.position()
      val share = HeapArrays.bytes(SpillCodec.FileOverheadBytes, 1)
      val written =
        scratch.use(share)(buffer => new Sink(channel, crc, buffer).writeBatch(batch, tags))
      spans = spans :+ BatchSpan(offset, written, batch.length, crc.getValue.toInt)

    def finish(): Unit =
      try
        require(!closed, "spill writer is closed")
        if (spans.isEmpty) then
          throw new IllegalArgumentException("spill needs at least one batch")
        val footerOffset = channel.position()
        val footer = footerBytes(spans)
        val crc = new CRC32
        val _ = writeFully(channel, crc, footer, checksum = true)
        val _ = writeFully(channel, crc, intBytes(crc.getValue.toInt), checksum = false)
        patchHeader(channel, tags.length, spans.length, footerOffset, footer.length)
      finally close()

    /** Marks this writer closed; a finished or aborted writer holds nothing after this. */
    def close(): Unit = closed = true

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private final class BatchIterator(
      channel: FileChannel,
      tags: Vector[Int],
      spans: Vector[BatchSpan],
  ) extends Iterator[ColumnBatch]
      with AutoCloseable:

    private val records = spans.toArray
    private var index = 0
    private var closed = false

    def hasNext: Boolean =
      if (closed) then false
      else if (index < records.length) then true
      else
        close()
        false

    def next(): ColumnBatch =
      if (!hasNext) then throw new NoSuchElementException("spill batch iterator is exhausted")
      val span = records(index)
      val bytes = readFully(channel, span.offset, span.length.toInt)
      val crc = new CRC32
      crc.update(bytes)
      if (crc.getValue.toInt != span.crc) then
        close()
        throw new IllegalStateException("spill CRC32 mismatch")
      val batch = decode(bytes, tags, span.rows)
      index += 1
      if (index == records.length) then close()
      batch

    def close(): Unit =
      if (!closed) then
        closed = true
        channel.close()

  private def readColumn(cursor: Cursor, tag: Int, rows: Int): Column =
    val validity = readValidity(cursor, rows)
    tag match
      case SpillLayout.Int32Tag => Int32Column.of(readInts(cursor, rows), validity, rows)
      case SpillLayout.Int64Tag => Int64Column.of(readLongs(cursor, rows), validity, rows)
      case SpillLayout.Int64AbsentTag =>
        val values = readLongs(cursor, rows)
        Int64Column.withAbsence(values, validity, readValidity(cursor, rows), rows)
      case SpillLayout.Utf8Tag =>
        val dictionary = readDictionary(cursor)
        DictUtf8Column.of(dictionary, readInts(cursor, rows), validity, rows)
      case SpillLayout.PackedTextTag =>
        val texts = readTexts(cursor)
        DictUtf8Column.of(texts, readInts(cursor, rows), validity, rows)
      case SpillLayout.Float64Tag =>
        Float64Column.of(readDoubles(cursor, rows), validity, rows)
      case SpillLayout.Float32Tag =>
        Float32Column.of(readFloats(cursor, rows), validity, rows)
      case SpillLayout.BoolTag =>
        BoolColumn.of(readBytes(cursor, rows), validity, rows)
      case SpillLayout.DateTag =>
        DateColumn.of(readInts(cursor, rows), validity, rows)
      case SpillLayout.TimestampTag =>
        TimestampColumn.of(readLongs(cursor, rows), validity, rows)
      case SpillLayout.TimeTag =>
        TimeColumn.of(readLongs(cursor, rows), validity, rows)
      case SpillLayout.BinaryTag =>
        val offsets = readOffsets(cursor, rows)
        val bytes = cursor.getBytes(offsets(rows))
        BinaryColumn.of(offsets, bytes, validity, rows)
      case SpillLayout.UuidTag =>
        UuidColumn.of(readLongs(cursor, rows), readLongs(cursor, rows), validity, rows)
      case SpillLayout.NestedTag => readNested(cursor, validity, rows)
      case tag if (tag & 0xff) == SpillLayout.DecimalTag =>
        SpillLayout.logicalType(tag, SpillLayout.Version) match
          case LogicalType.Decimal(precision, scale) =>
            readDecimals(cursor, precision, scale, validity, rows)
          case other =>
            throw new IllegalArgumentException(s"spill column tag $tag decoded to $other")
      case other =>
        throw new IllegalArgumentException(s"unknown spill column tag $other")

  private def readNested(cursor: Cursor, validity: Validity, rows: Int): Column =
    def child(count: Int): (Column, ColumnKind) =
      val column = readColumn(cursor, cursor.getInt, count)
      (column, WideBatch.kindOfType(column.logicalType))
    cursor.getInt match
      case 0 =>
        val children = readDictionary(cursor).toVector.map(name => (name, child(rows)))
        val fields = children.map { case (name, (_, kind)) => ColumnField(name, kind) }
        NestedColumn.struct(ColumnKind.Struct(fields), children.map(_._2._1), validity, rows)
      case 1 =>
        val offsets = readOffsets(cursor, rows)
        val (elements, kind) = child(offsets(rows))
        NestedColumn.repeated(ColumnKind.List(kind), offsets, Vector(elements), validity, rows)
      case 2 =>
        val offsets = readOffsets(cursor, rows)
        val (keys, key) = child(offsets(rows))
        val (values, value) = child(offsets(rows))
        NestedColumn
          .repeated(ColumnKind.Map(key, value), offsets, Vector(keys, values), validity, rows)
      case other => throw new IllegalArgumentException(s"unknown spilled nested form $other")

  private def readDecimals(
      cursor: Cursor,
      precision: Int,
      scale: Int,
      validity: Validity,
      rows: Int,
  ): Column =
    if precision <= DecimalRules.MaxPrecision || cursor.getInt == 0 then
      DecimalColumn.of(precision, scale, readLongs(cursor, rows), validity, rows)
    else
      val highs = readLongs(cursor, rows)
      Decimal128.column(precision, scale, highs, readLongs(cursor, rows), validity, rows)

  private def readTexts(cursor: Cursor): Texts =
    val form = cursor.getInt
    if form == 0 then Texts.of(readDictionary(cursor))
    else
      require(form == 1 || form == 2, s"unknown spilled text form $form")
      val count = cursor.getInt
      require(count >= 0, s"dictionary count must be >= 0, got $count")
      val starts = readOffsets(cursor, count)
      Texts.trusted(cursor.getBytes(starts(count)), starts, count, ascii = form == 2)

  private def readDictionary(cursor: Cursor): Array[String] =
    val count = cursor.getInt
    require(count >= 0, s"dictionary count must be >= 0, got $count")
    require(count.toLong <= cursor.remaining.toLong / 4L, "truncated spill dictionary")
    Array.tabulate(count) { _ =>
      val length = cursor.getInt
      require(length >= 0, s"dictionary code-unit count must be >= 0, got $length")
      require(cursor.remaining.toLong >= length.toLong * 2L, "truncated spill dictionary")
      readChars(cursor, length)
    }

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def readChars(cursor: Cursor, length: Int): String =
    val chars = new Array[Char](length)
    var index = 0
    while (index < length) {
      chars(index) = cursor.getChar
      index += 1
    }
    new String(chars)

  private def readValidity(cursor: Cursor, rows: Int): Validity =
    val count = cursor.getInt
    val expected = (rows + 63) >>> 6
    require(count == expected, s"validity words $count do not match row count $rows")
    val words = new Array[Long](count)
    (0 until count).foreach(index => words(index) = cursor.getLong)
    Validity.fromWords(words, rows)

  private def readInts(cursor: Cursor, rows: Int): Array[Int] =
    cursor.getInts(rows)

  // The offset validation walks the array by index; a while loop avoids an iterator allocation.
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def readOffsets(cursor: Cursor, rows: Int): Array[Int] =
    val offsets = readInts(cursor, rows + 1)
    require(offsets(0) == 0, "spill binary offsets must start at zero")
    var row = 1
    var previous = 0
    while (row <= rows) {
      require(offsets(row) >= previous, "spill binary offsets must not decrease")
      previous = offsets(row)
      row += 1
    }
    require(cursor.remaining >= previous, "truncated spill binary column")
    offsets

  private def readLongs(cursor: Cursor, rows: Int): Array[Long] =
    cursor.getLongs(rows)

  private def readDoubles(cursor: Cursor, rows: Int): Array[Double] =
    val values = new Array[Double](rows)
    (0 until rows).foreach(row => values(row) = cursor.getDouble)
    values

  private def readFloats(cursor: Cursor, rows: Int): Array[Float] =
    val values = new Array[Float](rows)
    (0 until rows).foreach(row => values(row) = cursor.getFloat)
    values

  private def readBytes(cursor: Cursor, rows: Int): Array[Byte] =
    cursor.getBytes(rows)

  private final class Cursor(bytes: Array[Byte]):
    private val buffer = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN)

    def remaining: Int = buffer.remaining

    def getInt: Int =
      require(buffer.remaining >= 4, "truncated spill file")
      buffer.getInt

    def getLong: Long =
      require(buffer.remaining >= 8, "truncated spill file")
      buffer.getLong

    def getInts(count: Int): Array[Int] =
      require(buffer.remaining.toLong >= count * 4L, "truncated spill file")
      val out = new Array[Int](count)
      buffer.asIntBuffer.get(out)
      val _ = buffer.position(buffer.position() + count * 4)
      out

    def getLongs(count: Int): Array[Long] =
      require(buffer.remaining.toLong >= count * 8L, "truncated spill file")
      val out = new Array[Long](count)
      buffer.asLongBuffer.get(out)
      val _ = buffer.position(buffer.position() + count * 8)
      out

    def getDouble: Double =
      require(buffer.remaining >= 8, "truncated spill file")
      buffer.getDouble

    def getFloat: Float =
      require(buffer.remaining >= 4, "truncated spill file")
      buffer.getFloat

    def getChar: Char =
      require(buffer.remaining >= 2, "truncated spill file")
      buffer.getChar

    def getBytes(count: Int): Array[Byte] =
      require(buffer.remaining >= count, "truncated spill file")
      val out = new Array[Byte](count)
      buffer.get(out)
      out
