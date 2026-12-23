package com.ewoodbury.scarlet.columnar

import java.nio.channels.FileChannel
import java.nio.charset.StandardCharsets
import java.nio.file.attribute.{FileAttribute, PosixFilePermission, PosixFilePermissions}
import java.nio.file.{FileSystems, Files, Path, StandardCopyOption, StandardOpenOption}
import java.nio.{ByteBuffer, ByteOrder}
import java.util.concurrent.atomic.AtomicReference
import java.util.zip.CRC32
import java.util.{Arrays, UUID}

import scala.annotation.{nowarn, tailrec}
import scala.util.control.NonFatal

import com.ewoodbury.scarlet.core.{DecimalRules, EngineConfig, QueryOptions, QueryOptionsAccess}

/**
 * Writes column batches to a file and reads them back.
 *
 * A spill file is a header, a payload, a footer, and a CRC32 of the footer. The header holds the
 * magic `SCRSPILL`, the version, the schema, the batch count, and the footer offset and length.
 * Each footer record holds the batch's file offset, byte length, row count, and a CRC32 of that
 * batch's bytes. Int32, Int64, Float64, Float32, and Bool columns are stored with their validity
 * words, then the values. A dictionary string column stores its validity words, then the
 * dictionary, then the codes. The dictionary is an int count followed by each entry's UTF-16
 * code-unit count and code units. A decimal column stores the same validity words and unscaled
 * longs. Precision and scale ride in the tag. A date column stores validity words and int days
 * since 1970-01-01; a timestamp column stores validity words and long microseconds; a time column
 * stores validity words and long microseconds since midnight. A zero-row batch is legal. Any other
 * column type is refused. The writer uses version 5. A version-2 file still reads Int32, Int64,
 * and Utf8Dict. A version-3 file also reads Float64, Float32, and Bool. A version-4 file also
 * reads decimals. A date, timestamp, or time tag in an older file is refused.
 *
 * The bytes are written to `<id>.<pid>.tmp`, fsynced, then moved into `<id>.<pid>.spill` with an
 * atomic move. `maxFiles` and `maxBytes` are exclusive upper bounds on the files this store has
 * published. A write that would reach either cap throws `IllegalStateException`, and the message
 * names `maxFiles` or `maxBytes`. The default directory is
 * `System.getProperty("java.io.tmpdir")/scarlet-spill`, which is outside the repository. The
 * constructor takes the directory explicitly so tests can pass their own.
 *
 * The spill directory may hold sensitive query data. On a POSIX file system a newly created spill
 * directory is created `rwx------` and a new temp spill file `rw-------` — the attributes are
 * passed at creation, so there is no window with default permissions, and the atomic move keeps
 * the file's permissions on the published `.spill`. An existing directory keeps its permissions:
 * the store never tightens a directory that is more permissive. On a file system without the
 * `posix` attribute view the directory and the files keep the platform defaults.
 *
 * [[sweep]] removes every `*.tmp` file and every spill file whose pid fails `pidIsAlive`. The
 * constructor runs that sweep before the first write, so opening a store drops temp files and
 * files left by a dead process.
 *
 * [[SpillStore.withSpill]] and [[close]] delete the files this store published. Both run on
 * success, on failure, and when the body is cancelled.
 * [[com.ewoodbury.scarlet.columnar.SpillStore.releaseJob]] closes leftover stores opened while
 * [[com.ewoodbury.scarlet.core.JobScope]] was bound to that job, so a job that skips `withSpill`
 * still drops its files.
 *
 * [[SpillFile.read]] returns every batch after the footer CRC and each batch CRC have been
 * checked. [[SpillFile.batches]] checks the footer CRC before the first batch and checks each
 * batch CRC before it yields that batch. The iterator retains the footer index, one batch, and
 * that batch's buffer.
 */
private[scarlet] final class SpillStore private (
    val directory: Path,
    val maxFiles: Int,
    val maxBytes: Long,
) extends AutoCloseable:

  private val published = new AtomicReference(Vector.empty[SpillStore.Stored])
  private val closed = new java.util.concurrent.atomic.AtomicBoolean(false)

  locally {
    require(maxFiles > 0, s"maxFiles must be > 0, got $maxFiles")
    require(maxBytes > 0L, s"maxBytes must be > 0, got $maxBytes")
    SpillStore.createPrivate(directory)
    sweep(SpillStore.processAlive)
    SpillJobs.register(this)
  }

  def write(batches: Vector[ColumnBatch]): SpillFile =
    val _ = SpillStore.preflight(batches)
    publish(SpillStore.columnTags(batches)) { sink =>
      batches.foreach(sink.write)
    }

  /**
   * Publishes one spill file whose batches are written as `emit` produces them. The temp file is
   * removed when `emit` throws, and nothing is published until the footer is in place.
   */
  private[columnar] def writeStreaming(
      schema: Vector[LogicalType],
  )(emit: SpillBatchWriter => Unit): SpillFile =
    schema.foreach { logicalType =>
      val _ = SpillLayout.tag(logicalType)
    }
    publish(schema.map(SpillLayout.tag))(emit)

  /** Publishes one file. Tag 4 is an `Int64` column with an absence bitmap. Tag 2 has none. */
  // Cleanup must delete temp/destination files even on OOM or other Error before rethrowing.
  @nowarn("id=E235")
  private def publish(tags: Vector[Int])(emit: SpillBatchWriter => Unit): SpillFile =
    synchronized {
      if (closed.get()) then throw new IllegalStateException("spill store is closed")
      tags.foreach { tag =>
        val _ = SpillLayout.logicalType(tag, SpillLayout.Version)
      }
      val records = published.get
      if (records.length + 1 >= maxFiles) then
        throw new IllegalStateException(s"spill maxFiles cap is $maxFiles")
      val pid = ProcessHandle.current().pid
      val id = UUID.randomUUID.toString
      val temporary = directory.resolve(s"$id.$pid.tmp")
      val destination = directory.resolve(s"$id.$pid.spill")
      val channel =
        try SpillStore.openPrivateTemporary(temporary)
        catch
          case thrown: Throwable =>
            val _ = Files.deleteIfExists(temporary)
            throw thrown
      try SpillCodec.writeChannel(channel, tags)(emit)
      catch
        case thrown: Throwable =>
          try channel.close()
          catch case NonFatal(_) => ()
          val _ = Files.deleteIfExists(temporary)
          throw thrown
      try channel.close()
      catch
        case thrown: Throwable =>
          val _ = Files.deleteIfExists(temporary)
          throw thrown
      val size = Files.size(temporary)
      val used = records.foldLeft(0L)((total, record) => total + record.bytes)
      if (used >= maxBytes || size >= maxBytes - used) then
        val _ = Files.deleteIfExists(temporary)
        throw new IllegalStateException(s"spill maxBytes cap is $maxBytes")
      try
        Files.move(temporary, destination, StandardCopyOption.ATOMIC_MOVE)
        SpillStore.syncDirectory(directory)
      catch
        case thrown: Throwable =>
          val _ = Files.deleteIfExists(temporary)
          throw thrown
      try
        val _ = published.updateAndGet(current => current :+ SpillStore.Stored(destination, size))
      catch
        case thrown: Throwable =>
          try
            val _ = Files.deleteIfExists(destination)
          catch case _: java.io.IOException => ()
          throw thrown
      SpillPublish.note(size)
      new SpillFile(destination, forget)
    }

  /** Drops one published file and frees its share of the caps. */
  private def forget(location: Path): Unit =
    // Untrack only after the file is gone. A failed delete keeps the record so `close` can retry
    // and the caps still count the bytes.
    val _ = Files.deleteIfExists(location)
    val _ = published.updateAndGet(current => current.filterNot(_.path == location))

  /**
   * Deletes temp files and spill files whose process is gone. The constructor calls this with the
   * operating system's liveness check before any write.
   */
  def sweep(pidIsAlive: Long => Boolean): Unit = synchronized {
    val removed = SpillStore.listFiles(directory).filter { path =>
      Files.isRegularFile(path) && SpillStore.condemned(path.getFileName.toString, pidIsAlive)
    }
    // A temp file belongs to the process in its name; a live writer keeps it.
    val gone = removed.filter { path =>
      try
        val _ = Files.deleteIfExists(path)
        true
      catch case NonFatal(_) => false
    }.toSet
    val _ =
      published.updateAndGet(current => current.filterNot(record => gone.contains(record.path)))
  }

  /** Deletes every file this store has published. A second call is a no-op. */

  /**
   * Opens a spill file that can be written one batch at a time and published with
   * [[SpillWriter.finish]]. An unused writer should be aborted so the temp file is removed.
   */
  // Cleanup must close the channel and delete the temp file even on OOM before rethrowing.
  @nowarn("id=E235")
  def openWriter(schema: IndexedSeq[LogicalType]): SpillWriter =
    schema.foreach { logicalType =>
      val _ = SpillLayout.tag(logicalType)
    }
    val tags = schema.map(SpillLayout.tag).toVector
    synchronized {
      if (closed.get()) then throw new IllegalStateException("spill store is closed")
      tags.foreach { tag =>
        val _ = SpillLayout.logicalType(tag, SpillLayout.Version)
      }
      val pid = ProcessHandle.current().pid
      val id = UUID.randomUUID.toString
      val temporary = directory.resolve(s"$id.$pid.tmp")
      val destination = directory.resolve(s"$id.$pid.spill")
      val channel =
        try SpillStore.openPrivateTemporary(temporary)
        catch
          case thrown: Throwable =>
            val _ = Files.deleteIfExists(temporary)
            throw thrown
      try
        val inner = SpillCodec.begin(channel, tags)
        val writer = new SpillWriter(this, inner, channel, temporary, destination)
        pendingAdd(writer)
        writer
      catch
        case thrown: Throwable =>
          try channel.close()
          catch case NonFatal(_) => ()
          val _ = Files.deleteIfExists(temporary)
          throw thrown
    }

  private val pending = new AtomicReference(Vector.empty[SpillWriter])

  private def pendingAdd(writer: SpillWriter): Unit =
    val _ = pending.updateAndGet(_ :+ writer)

  private[columnar] def pendingRemove(writer: SpillWriter): Unit =
    val _ = pending.updateAndGet(_.filterNot(w => w eq writer))

  private[columnar] def publishFinished(destination: Path, size: Long): SpillFile =
    synchronized {
      if (closed.get()) then throw new IllegalStateException("spill store is closed")
      val records = published.get
      if (records.length + 1 >= maxFiles) then
        throw new IllegalStateException(s"spill maxFiles cap is $maxFiles")
      val used = records.foldLeft(0L)((total, record) => total + record.bytes)
      if (used >= maxBytes || size >= maxBytes - used) then
        throw new IllegalStateException(s"spill maxBytes cap is $maxBytes")
      val _ = published.updateAndGet(current => current :+ SpillStore.Stored(destination, size))
      SpillPublish.note(size)
      new SpillFile(destination, forget)
    }

  def close(): Unit =
    SpillJobs.unregister(this)
    val leftover = pending.getAndSet(Vector.empty[SpillWriter])
    leftover.foreach(_.abort())
    val records = synchronized {
      if (closed.getAndSet(true)) then Vector.empty[SpillStore.Stored]
      else published.getAndSet(Vector.empty[SpillStore.Stored])
    }
    records.foreach { record =>
      try
        val _ = Files.deleteIfExists(record.path)
      catch case NonFatal(_) => ()
    }

private[scarlet] object SpillStore:

  /** Exclusive cap. A store may publish at most `DefaultMaxFiles - 1` files. */
  val DefaultMaxFiles: Int = 1024

  /** Exclusive cap, 8 GiB. A store may publish at most one byte less than this. */
  val DefaultMaxBytes: Long = 8L * 1024L * 1024L * 1024L

  /** `java.io.tmpdir/scarlet-spill`. Never a directory inside the repository. */
  def defaultDirectory: Path =
    Path.of(System.getProperty("java.io.tmpdir"), "scarlet-spill")

  /** True when the default file system carries the `posix` attribute view. */
  private def posixSupported: Boolean =
    FileSystems.getDefault.supportedFileAttributeViews.contains("posix")

  /** `rwx------` for a new spill directory; empty when POSIX is unavailable. */
  private def directoryAttributes: Seq[FileAttribute[java.util.Set[PosixFilePermission]]] =
    if posixSupported then
      Seq(
        PosixFilePermissions.asFileAttribute(
          java.util.Set.of(
            PosixFilePermission.OWNER_READ,
            PosixFilePermission.OWNER_WRITE,
            PosixFilePermission.OWNER_EXECUTE,
          ),
        ),
      )
    else Seq.empty

  /** `rw-------` for a new temp spill file; empty when POSIX is unavailable. */
  private def fileAttributes: Seq[FileAttribute[java.util.Set[PosixFilePermission]]] =
    if posixSupported then
      Seq(
        PosixFilePermissions.asFileAttribute(
          java.util.Set.of(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE),
        ),
      )
    else Seq.empty

  /**
   * Creates `directory` and any missing parent with POSIX `rwx------`, so a spill directory that
   * may hold sensitive query data is private to the owning user. Only the directories this call
   * creates get the attribute; an existing directory keeps its permissions. Off POSIX the platform
   * default applies.
   */
  private[columnar] def createPrivate(directory: Path): Unit =
    val _ = Files.createDirectories(directory, directoryAttributes*)

  /** Opens `temporary` `CREATE_NEW` for writing; `rw-------` at creation on POSIX. */
  private def openPrivateTemporary(temporary: Path): FileChannel =
    FileChannel.open(
      temporary,
      java.util.Set.of(StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE),
      fileAttributes*,
    )

  /**
   * How many ways to split a side that is over budget.
   *
   * Two when there are at least two rows, so the exchange actually partitions. The count grows
   * with `estimate / budget`. The count is capped at the row count because a hash split cannot
   * divide one key (a hot key still lands in one piece), and capped at `spillMaxFiles - 1` because
   * every piece publishes at least one file.
   */
  private[scarlet] def splitCount(rows: Int, estimated: Long, conf: EngineConfig): Int =
    val room = math.max(1, conf.spillMaxFiles - 1)
    val cap = math.min(math.max(rows, 1), room)
    val splits = divideCeil(estimated, math.max(conf.spillBudgetBytes, 1L))
    val wanted = if (rows >= 2) math.max(2, splits) else 1
    math.min(wanted, cap)

  /** `spillDirectory` when set, otherwise [[defaultDirectory]]. */
  private[scarlet] def directory(conf: EngineConfig): Path =
    if (conf.spillDirectory.isEmpty) then defaultDirectory
    else Path.of(conf.spillDirectory)

  private def divideCeil(numerator: Long, denominator: Long): Int =
    // `numerator + denominator - 1` can wrap for an input far beyond `Int` rows; unreachable from
    // the retained-bytes estimates, and left byte-identical on purpose.
    val quotient = math.max(0L, (numerator + denominator - 1L) / denominator)
    if (quotient > Int.MaxValue.toLong) Int.MaxValue else quotient.toInt

  /**
   * Opens a store with the given caps, unless `QueryOptions` bound on the calling thread carry
   * per-query spill caps: those replace the given caps for stores this thread opens, with the same
   * exclusive-upper-bound semantics.
   */
  def open(directory: Path, maxFiles: Int, maxBytes: Long): SpillStore =
    val options = QueryOptions.current
    new SpillStore(
      directory,
      QueryOptionsAccess.spillMaxFiles(options).getOrElse(maxFiles),
      QueryOptionsAccess.spillMaxBytes(options).getOrElse(maxBytes),
    )

  def open(directory: Path): SpillStore =
    open(directory, DefaultMaxFiles, DefaultMaxBytes)

  def open(): SpillStore = open(defaultDirectory)

  /** Closes leftover stores (and their files) tagged with `jobId`. */
  def releaseJob(jobId: Long): Unit = SpillJobs.releaseJob(jobId)

  /**
   * Opens a store on `dir` and deletes its files when `body` returns, throws, or is cancelled.
   * Caps are the defaults.
   */
  def withSpill[A](dir: Path)(body: SpillStore => A): A =
    withSpill(dir, DefaultMaxFiles, DefaultMaxBytes)(body)

  /** Same cleanup as [[withSpill]], with explicit caps. */
  def withSpill[A](dir: Path, maxFiles: Int, maxBytes: Long)(body: SpillStore => A): A =
    val store = open(dir, maxFiles, maxBytes)
    try body(store)
    finally store.close()

  private[columnar] final case class Stored(path: Path, bytes: Long)

  private val FinalName = """(.+)\.(\d+)\.spill""".r

  private def processAlive(pid: Long): Boolean =
    val handle = ProcessHandle.of(pid)
    handle.isPresent && handle.get.isAlive

  /**
   * Header tags for `batches`. An `Int64` ordinal is tag 4 when any batch stores an absence bitmap
   * there. Every other ordinal keeps [[SpillLayout.tag]]. A file with no absence stays tag 2 and
   * writes no extra bytes.
   */
  private def columnTags(batches: Vector[ColumnBatch]): Vector[Int] =
    val schema = batches.headOption match
      case Some(batch) => batch.schema
      case None => throw new IllegalArgumentException("spill needs at least one batch")
    schema.zipWithIndex.map { (logicalType, ordinal) =>
      val absent = batches.exists { batch =>
        batch.columns.lift(ordinal) match
          case Some(column: Int64Column) => column.absence.isDefined
          case _ => false
      }
      if (absent) then SpillLayout.Int64AbsentTag else SpillLayout.tag(logicalType)
    }.toVector

  private def preflight(batches: Vector[ColumnBatch]): Vector[LogicalType] =
    val schema = batches.headOption match
      case Some(batch) => batch.schema.toVector
      case None => throw new IllegalArgumentException("spill needs at least one batch")
    batches.foreach(batch => require(batch.schema == schema, "spill batches must share a schema"))
    schema

  private def condemned(name: String, pidIsAlive: Long => Boolean): Boolean =
    val trimmed = if (name.endsWith(".tmp")) then name.dropRight(4) else name
    val digits =
      if (name.endsWith(".tmp")) then
        trimmed.lastIndexOf('.') match
          case at if at >= 0 => Some(trimmed.substring(at + 1))
          case _ => None
      else
        name match
          case FinalName(_, found) => Some(found)
          case _ => None
    digits.flatMap(parsePid) match
      case Some(pid) => !pidIsAlive(pid)
      case None =>
        // A temp file without a pid cannot be attributed; leave it for a human.
        false

  private def parsePid(digits: String): Option[Long] =
    if (digits.length > 19) then None
    else
      try Some(java.lang.Long.parseLong(digits))
      catch case _: NumberFormatException => None

  /**
   * Forces the directory entry after a rename, so a crash cannot lose the file's name. Not every
   * platform allows opening a directory for read, so a failure here is not fatal.
   */
  private[columnar] def syncDirectory(directory: Path): Unit =
    try
      val channel = FileChannel.open(directory, StandardOpenOption.READ)
      try channel.force(true)
      finally channel.close()
    catch case _: java.io.IOException => ()

  /** Lists the files in a spill directory. Tests use this to assert cleanup. */
  private[scarlet] def listForTest(directory: Path): Vector[Path] = listFiles(directory)

  private def listFiles(directory: Path): Vector[Path] =
    if (!Files.isDirectory(directory)) then Vector.empty
    else
      val stream = Files.newDirectoryStream(directory)
      try collect(stream.iterator(), Vector.empty)
      finally stream.close()

  @tailrec
  private def collect(iterator: java.util.Iterator[Path], acc: Vector[Path]): Vector[Path] =
    if (iterator.hasNext) then collect(iterator, acc :+ iterator.next())
    else acc

/** One published spill file. [[read]] and [[batches]] check checksums before they return rows. */
private[scarlet] final class SpillFile private[columnar] (
    val location: Path,
    release: Path => Unit,
):

  def read(): Vector[ColumnBatch] = SpillCodec.read(location)

  /**
   * Batches in file order, one at a time. The footer CRC is checked before this returns the first
   * batch. Each batch CRC is checked before that batch is returned. The channel closes when the
   * iterator is exhausted, when a checksum fails, and when `AutoCloseable.close` runs.
   */
  def batches(): Iterator[ColumnBatch] & AutoCloseable = SpillCodec.batches(location)

  def delete(): Unit = release(location)

/** Accepts one batch of a spill file that is still being written. */
private[columnar] trait SpillBatchWriter:

  def write(batch: ColumnBatch): Unit

/** Little-endian layout shared by the writer, the reader, and the tests that corrupt a file. */
private[columnar] object SpillLayout:

  val MagicText: String = "SCRSPILL"

  /** Writer version. Readers also accept versions 2 through 5. */
  val Version: Int = 6

  /** Float and bool tags exist from this version on. */
  val FloatVersion: Int = 3

  /** Decimal tags exist from this version on. */
  val DecimalVersion: Int = 4

  /** Date, timestamp, and time tags exist from this version on. */
  val TemporalVersion: Int = 5

  /** Binary and uuid tags exist from this version on. */
  val BinaryVersion: Int = 6

  val Int32Tag: Int = 1
  val Int64Tag: Int = 2
  val Utf8Tag: Int = 3

  /** An `Int64` column that also stores an outer-join absence bitmap. Present since version 2. */
  val Int64AbsentTag: Int = 4
  val Float64Tag: Int = 5
  val Float32Tag: Int = 6
  val BoolTag: Int = 7

  /** Low byte of a decimal tag. The next byte is precision. The byte after that is scale. */
  val DecimalTag: Int = 8

  /** A date tag, present since version 5. The payload is int days since 1970-01-01. */
  val DateTag: Int = 9

  /** A timestamp tag, present since version 5. The payload is long microseconds. */
  val TimestampTag: Int = 10

  /** A time tag, present since version 5. The payload is long microseconds since midnight. */
  val TimeTag: Int = 11

  /**
   * A binary tag, present since version 6. The payload is validity, `length + 1` little-endian
   * offsets, and the raw bytes up to the last offset.
   */
  val BinaryTag: Int = 12

  /**
   * A uuid tag, present since version 6. The payload is validity, then `length` most-significant
   * longs, then `length` least-significant longs.
   */
  val UuidTag: Int = 13

  /** Offset, length, row count, and the CRC32 of that batch. */
  val FooterEntryBytes: Int = 24

  def magic: Array[Byte] = MagicText.getBytes(StandardCharsets.US_ASCII)

  def headerSize(columnCount: Int): Int = 32 + columnCount * 4

  /** File offset of the batch-count field. */
  def batchCountField(columnCount: Int): Int = 16 + columnCount * 4

  /** File offset of the footer-offset field. */
  def footerField(columnCount: Int): Int = 20 + columnCount * 4

  def tag(logicalType: LogicalType): Int = logicalType match
    case LogicalType.Int32 => Int32Tag
    case LogicalType.Int64 => Int64Tag
    case LogicalType.Utf8Dict => Utf8Tag
    case LogicalType.Float64 => Float64Tag
    case LogicalType.Float32 => Float32Tag
    case LogicalType.Bool => BoolTag
    case LogicalType.Decimal(precision, scale) =>
      DecimalRules.check(precision, scale)
      DecimalTag | (precision << 8) | (scale << 16)
    case LogicalType.Date => DateTag
    case LogicalType.Timestamp => TimestampTag
    case LogicalType.Time => TimeTag
    case LogicalType.Binary => BinaryTag
    case LogicalType.Uuid => UuidTag

  /**
   * Column type of `tag` in a file of `version`. Float and bool tags need version 3. A decimal tag
   * needs version 4. Date, timestamp, and time tags need version 5. Binary and uuid tags need
   * version 6, so an older file that carries one is refused here.
   */
  def logicalType(tag: Int, version: Int): LogicalType =
    if (version >= DecimalVersion && (tag & 0xff) == DecimalTag) then
      val precision = (tag >>> 8) & 0xff
      val scale = (tag >>> 16) & 0xff
      DecimalRules.check(precision, scale)
      LogicalType.Decimal(precision, scale)
    else
      tag match
        case Int32Tag => LogicalType.Int32
        case Int64Tag | Int64AbsentTag => LogicalType.Int64
        case Utf8Tag => LogicalType.Utf8Dict
        case Float64Tag if version >= FloatVersion => LogicalType.Float64
        case Float32Tag if version >= FloatVersion => LogicalType.Float32
        case BoolTag if version >= FloatVersion => LogicalType.Bool
        case DateTag if version >= TemporalVersion => LogicalType.Date
        case TimestampTag if version >= TemporalVersion => LogicalType.Timestamp
        case TimeTag if version >= TemporalVersion => LogicalType.Time
        case BinaryTag if version >= BinaryVersion => LogicalType.Binary
        case UuidTag if version >= BinaryVersion => LogicalType.Uuid
        case other => throw new IllegalArgumentException(s"unknown spill column tag $other")

  def accepts(version: Int): Boolean =
    version == 2 || version == FloatVersion || version == DecimalVersion ||
      version == TemporalVersion || version == Version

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
  def batches(location: Path): Iterator[ColumnBatch] & AutoCloseable =
    require(Files.isRegularFile(location), s"spill file is missing: $location")
    val channel = FileChannel.open(location, StandardOpenOption.READ)
    try open(channel)
    catch
      case thrown: Throwable =>
        channel.close()
        throw thrown

  private def open(channel: FileChannel): BatchIterator =
    val size = channel.size()
    val prefix = readFully(channel, 0L, SpillLayout.headerSize(0))
    val columnCount = columnCountOf(prefix)
    val headerSize = SpillLayout.headerSize(columnCount)
    val header =
      if (columnCount == 0) then prefix
      else concat(prefix, readFully(channel, prefix.length.toLong, headerSize - prefix.length))
    val parsed = parseHeader(header)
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
      case utf8: DictUtf8Column =>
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
          writeLongs(channel, crc, decimal.values, decimal.length)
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

  private def writeInts(
      channel: FileChannel,
      crc: CRC32,
      values: Array[Int],
      length: Int,
  ): Long =
    val buffer = ByteBuffer.allocate(length * 4).order(ByteOrder.LITTLE_ENDIAN)
    (0 until length).foreach(row => buffer.putInt(values(row)))
    writeFully(channel, crc, buffer.array(), checksum = true)

  private def writeLongs(
      channel: FileChannel,
      crc: CRC32,
      values: Array[Long],
      length: Int,
  ): Long =
    val buffer = ByteBuffer.allocate(length * 8).order(ByteOrder.LITTLE_ENDIAN)
    (0 until length).foreach(row => buffer.putLong(values(row)))
    writeFully(channel, crc, buffer.array(), checksum = true)

  private def writeDoubles(
      channel: FileChannel,
      crc: CRC32,
      values: Array[Double],
      length: Int,
  ): Long =
    val buffer = ByteBuffer.allocate(length * 8).order(ByteOrder.LITTLE_ENDIAN)
    (0 until length).foreach(row => buffer.putDouble(values(row)))
    writeFully(channel, crc, buffer.array(), checksum = true)

  private def writeFloats(
      channel: FileChannel,
      crc: CRC32,
      values: Array[Float],
      length: Int,
  ): Long =
    val buffer = ByteBuffer.allocate(length * 4).order(ByteOrder.LITTLE_ENDIAN)
    (0 until length).foreach(row => buffer.putFloat(values(row)))
    writeFully(channel, crc, buffer.array(), checksum = true)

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
    tags.foreach { tag =>
      val _ = SpillLayout.logicalType(tag, version)
    }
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
    new ColumnBatch(
      tags.map(tag => SpillLayout.logicalType(tag, SpillLayout.Version)),
      columns,
      rows,
    )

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
  private[columnar] final class Writer(channel: FileChannel, tags: Vector[Int])
      extends SpillBatchWriter:

    private val schema = tags.map(tag => SpillLayout.logicalType(tag, SpillLayout.Version))
    private var spans = Vector.empty[BatchSpan]

    def write(batch: ColumnBatch): Unit =
      require(batch.schema == schema, "spill batches must share a schema")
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
      patchHeader(channel, schema.length, spans.length, footerOffset, footer.length)
      channel.force(true)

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
      case tag if (tag & 0xff) == SpillLayout.DecimalTag =>
        SpillLayout.logicalType(tag, SpillLayout.Version) match
          case LogicalType.Decimal(precision, scale) =>
            DecimalColumn.of(precision, scale, readLongs(cursor, rows), validity, rows)
          case other =>
            throw new IllegalArgumentException(s"spill column tag $tag decoded to $other")
      case other =>
        throw new IllegalArgumentException(s"unknown spill column tag $other")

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
    val values = new Array[Int](rows)
    (0 until rows).foreach(row => values(row) = cursor.getInt)
    values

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
    val values = new Array[Long](rows)
    (0 until rows).foreach(row => values(row) = cursor.getLong)
    values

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
