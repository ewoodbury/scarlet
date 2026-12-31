package com.ewoodbury.scarlet.columnar.internal

import java.nio.channels.FileChannel
import java.nio.file.{Files, Path, StandardOpenOption}
import java.nio.{ByteBuffer, ByteOrder}
import java.util.Arrays
import java.util.zip.CRC32

import scala.annotation.nowarn

import com.ewoodbury.scarlet.core.internal.{DecimalRules, Texts}
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

private[columnar] object SpillCodec:

  private final case class BatchSpan(offset: Long, length: Long, rows: Int, crc: Int)

  def writeChannel(
      channel: FileChannel,
      tags: Vector[Int],
  )(emit: SpillBatchWriter => Unit): Unit =
    val writer = begin(channel, tags)
    emit(writer)
    writer.finish()

  def begin(channel: FileChannel, tags: Vector[Int]): Writer =
    val header = headerBytes(tags, 0, 0L, 0)
    val ignored = new CRC32
    val _ = writeFully(channel, ignored, header, checksum = false)
    new Writer(channel, tags)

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

  private def writeBatch(
      channel: FileChannel,
      crc: CRC32,
      batch: ColumnBatch,
      tags: Vector[Int],
  ): Long =
    batch.columns.zip(tags).foldLeft(0L) { case (written, (column, tag)) =>
      written + writeColumn(channel, crc, column, tag)
    }

  private def writeColumn(channel: FileChannel, crc: CRC32, column: Column, tag: Int): Long =
    column match
      case int32: Int32Column =>
        if (int32.absence.isDefined) then
          throw new IllegalArgumentException("an absent column cannot be spilled")
        writeValidity(channel, crc, int32.validity, int32.length) +
          writeInts(channel, crc, int32.values, int32.length)
      case int64: Int64Column if tag == SpillLayout.Int64AbsentTag =>
        writeValidity(channel, crc, int64.validity, int64.length) +
          writeLongs(channel, crc, int64.values, int64.length) +
          writeAbsence(channel, crc, int64)
      case int64: Int64Column =>
        if (int64.absence.isDefined) then
          throw new IllegalArgumentException(
            "an absent long column cannot be spilled through a stream",
          )
        writeValidity(channel, crc, int64.validity, int64.length) +
          writeLongs(channel, crc, int64.values, int64.length)
      case text: DictUtf8Column if tag == SpillLayout.PackedTextTag =>
        // A batch split off a larger one still names the texts of all of it.
        val own = SpillTexts.used(text)
        writeValidity(channel, crc, text.validity, text.length) +
          writeTexts(channel, crc, own.texts) +
          writeInts(channel, crc, own.codes, text.length)
      case text: DictUtf8Column =>
        val utf8 = text.fitted(text.length)
        writeValidity(channel, crc, utf8.validity, utf8.length) +
          writeDictionary(channel, crc, utf8.dictionary) +
          writeInts(channel, crc, utf8.codes, utf8.length)
      case float64: Float64Column =>
        writeValidity(channel, crc, float64.validity, float64.length) +
          writeDoubles(channel, crc, float64.values, float64.length)
      case float32: Float32Column =>
        writeValidity(channel, crc, float32.validity, float32.length) +
          writeFloats(channel, crc, float32.values, float32.length)
      case bools: BoolColumn =>
        writeValidity(channel, crc, bools.validity, bools.length) +
          writeBytes(channel, crc, bools.values, bools.length)
      case decimal: DecimalColumn =>
        writeValidity(channel, crc, decimal.validity, decimal.length) +
          writeDecimals(channel, crc, decimal)
      case date: DateColumn =>
        writeValidity(channel, crc, date.validity, date.length) +
          writeInts(channel, crc, date.values, date.length)
      case stamps: TimestampColumn =>
        writeValidity(channel, crc, stamps.validity, stamps.length) +
          writeLongs(channel, crc, stamps.values, stamps.length)
      case times: TimeColumn =>
        writeValidity(channel, crc, times.validity, times.length) +
          writeLongs(channel, crc, times.values, times.length)
      case binary: BinaryColumn =>
        writeValidity(channel, crc, binary.validity, binary.length) +
          writeInts(channel, crc, binary.offsets, binary.length + 1) +
          writeBytes(channel, crc, binary.bytes, binary.offsets(binary.length))
      case uuid: UuidColumn =>
        writeValidity(channel, crc, uuid.validity, uuid.length) +
          writeLongs(channel, crc, uuid.msbs, uuid.length) +
          writeLongs(channel, crc, uuid.lssbs, uuid.length)
      case nested: NestedColumn =>
        writeValidity(channel, crc, nested.validity, nested.length) +
          writeNested(channel, crc, nested)

  /** A batch split off a larger one shares its elements, so only those of its own rows go out. */
  private def writeNested(channel: FileChannel, crc: CRC32, nested: NestedColumn): Long =
    def number(value: Int): Long = writeFully(channel, crc, intBytes(value), checksum = true)
    def children(first: Int, count: Int): Long =
      nested.children.foldLeft(0L) { (written, child) =>
        val own =
          if first == 0 && child.length == count then child
          else ColumnBatches.childSlice(child, first, count)
        val tag = own.logicalType match
          case LogicalType.Utf8Dict => SpillLayout.PackedTextTag
          case other => SpillLayout.tag(other)
        written + number(tag) + writeColumn(channel, crc, own, tag)
      }
    def repeated(form: Int): Long =
      val first = nested.offsets(0)
      val offsets = Array.tabulate(nested.length + 1)(row => nested.offsets(row) - first)
      number(form) + writeInts(channel, crc, offsets, offsets.length) +
        children(first, offsets(nested.length))
    nested.kind match
      case ColumnKind.Struct(fields) =>
        number(0) + writeDictionary(channel, crc, fields.map(_.name).toArray) +
          children(0, nested.length)
      case ColumnKind.List(_) => repeated(1)
      case ColumnKind.Map(_, _) => repeated(2)

  /** One long per row. A kind of more than 18 digits first says whether the high halves follow. */
  private def writeDecimals(channel: FileChannel, crc: CRC32, decimal: DecimalColumn): Long =
    val form =
      if decimal.precision <= DecimalRules.MaxPrecision then 0L
      else writeFully(channel, crc, intBytes(if decimal.isWide then 1 else 0), checksum = true)
    val high =
      if decimal.isWide then writeLongs(channel, crc, decimal.highs, decimal.length) else 0L
    form + high + writeLongs(channel, crc, decimal.lows, decimal.length)

  private def writeTexts(channel: FileChannel, crc: CRC32, texts: Texts): Long =
    if !texts.encoded then
      writeFully(channel, crc, intBytes(0), checksum = true) +
        writeDictionary(channel, crc, texts.all)
    else
      val (bytes, starts) = texts.stored
      writeFully(channel, crc, intBytes(if texts.ascii then 2 else 1), checksum = true) +
        writeFully(channel, crc, intBytes(texts.length), checksum = true) +
        writeInts(channel, crc, starts, texts.length + 1) +
        writeBytes(channel, crc, bytes, starts(texts.length))

  /**
   * Count, then each entry's UTF-16 code-unit count and code units. UTF-16 is lossless for every
   * JVM string, including an unpaired surrogate, which UTF-8 would replace. Codes are written by
   * the caller.
   */
  private def writeDictionary(
      channel: FileChannel,
      crc: CRC32,
      dictionary: Array[String],
  ): Long =
    val counted = writeFully(channel, crc, intBytes(dictionary.length), checksum = true)
    dictionary.foldLeft(counted) { (written, entry) =>
      written +
        writeFully(channel, crc, intBytes(entry.length), checksum = true) +
        writeChars(channel, crc, entry)
    }

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def writeChars(channel: FileChannel, crc: CRC32, text: String): Long =
    val buffer = ByteBuffer.allocate(text.length * 2).order(ByteOrder.LITTLE_ENDIAN)
    var index = 0
    while (index < text.length) {
      buffer.putChar(text.charAt(index))
      index += 1
    }
    writeFully(channel, crc, buffer.array(), checksum = true)

  private def writeValidity(
      channel: FileChannel,
      crc: CRC32,
      validity: Validity,
      length: Int,
  ): Long =
    val count = (length + 63) >>> 6
    val words = Arrays.copyOf(validity.words, count)
    val tail = length & 63
    if (tail != 0 && count > 0) then words(count - 1) = words(count - 1) & ((1L << tail) - 1L)
    val buffer = ByteBuffer.allocate(4 + count * 8).order(ByteOrder.LITTLE_ENDIAN)
    buffer.putInt(count)
    words.foreach(word => buffer.putLong(word))
    writeFully(channel, crc, buffer.array(), checksum = true)

  private def writeNumeric(
      channel: FileChannel,
      crc: CRC32,
      bytes: Int,
      fill: ByteBuffer => Unit,
  ): Long =
    val buffer = ByteBuffer.allocate(bytes).order(ByteOrder.LITTLE_ENDIAN)
    fill(buffer)
    writeFully(channel, crc, buffer.array(), checksum = true)

  private def writeInts(
      channel: FileChannel,
      crc: CRC32,
      values: Array[Int],
      length: Int,
  ): Long =
    writeNumeric(
      channel,
      crc,
      length * 4,
      buffer => { val _ = buffer.asIntBuffer().put(values, 0, length) },
    )

  private def writeLongs(
      channel: FileChannel,
      crc: CRC32,
      values: Array[Long],
      length: Int,
  ): Long =
    writeNumeric(
      channel,
      crc,
      length * 8,
      buffer => { val _ = buffer.asLongBuffer().put(values, 0, length) },
    )

  private def writeDoubles(
      channel: FileChannel,
      crc: CRC32,
      values: Array[Double],
      length: Int,
  ): Long =
    writeNumeric(
      channel,
      crc,
      length * 8,
      buffer => { val _ = buffer.asDoubleBuffer().put(values, 0, length) },
    )

  private def writeFloats(
      channel: FileChannel,
      crc: CRC32,
      values: Array[Float],
      length: Int,
  ): Long =
    writeNumeric(
      channel,
      crc,
      length * 4,
      buffer => { val _ = buffer.asFloatBuffer().put(values, 0, length) },
    )

  private def writeBytes(
      channel: FileChannel,
      crc: CRC32,
      values: Array[Byte],
      length: Int,
  ): Long =
    val buffer = ByteBuffer.allocate(length)
    buffer.put(values, 0, length)
    writeFully(channel, crc, buffer.array(), checksum = true)

  private def writeAbsence(channel: FileChannel, crc: CRC32, column: Int64Column): Long =
    val bits = column.absence.getOrElse {
      val words = (column.length + 63) >>> 6
      Validity.fromWords(new Array[Long](words), column.length)
    }
    writeValidity(channel, crc, bits, column.length)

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

  // FileChannel.write may return after a short write, so the loop drains the buffer.
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def writeFully(
      channel: FileChannel,
      crc: CRC32,
      bytes: Array[Byte],
      checksum: Boolean,
  ): Long =
    if (checksum) then crc.update(bytes)
    val buffer = ByteBuffer.wrap(bytes)
    var pending = buffer.hasRemaining
    while (pending) {
      channel.write(buffer)
      pending = buffer.hasRemaining
    }
    bytes.length.toLong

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
  private[columnar] final class Writer(channel: FileChannel, val tags: Vector[Int])
      extends SpillBatchWriter:

    private var schema = Option.empty[Vector[LogicalType]]
    private var spans = Vector.empty[BatchSpan]

    def write(batch: ColumnBatch): Unit =
      val shared = schema.fold {
        batch.schema.sizeCompare(tags) == 0 &&
        tags.zip(batch.schema).forall(SpillLayout.holds(_, _))
      }(_ == batch.schema)
      require(shared, "spill batches must share a schema")
      schema = Some(batch.schema.toVector)
      val crc = new CRC32
      val offset = channel.position()
      val written = writeBatch(channel, crc, batch, tags)
      spans = spans :+ BatchSpan(offset, written, batch.length, crc.getValue.toInt)

    def finish(): Unit =
      if (spans.isEmpty) then throw new IllegalArgumentException("spill needs at least one batch")
      val footerOffset = channel.position()
      val footer = footerBytes(spans)
      val crc = new CRC32
      val _ = writeFully(channel, crc, footer, checksum = true)
      val _ = writeFully(channel, crc, intBytes(crc.getValue.toInt), checksum = false)
      patchHeader(channel, tags.length, spans.length, footerOffset, footer.length)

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
