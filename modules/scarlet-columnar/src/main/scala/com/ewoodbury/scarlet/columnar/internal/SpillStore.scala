package com.ewoodbury.scarlet.columnar.internal

import java.io.IOException
import java.nio.channels.{ClosedChannelException, FileChannel}
import java.nio.charset.StandardCharsets
import java.nio.file.attribute.{FileAttribute, PosixFilePermission, PosixFilePermissions}
import java.nio.file.{FileSystems, Files, Path, StandardCopyOption, StandardOpenOption}
import java.util.UUID
import java.util.concurrent.atomic.AtomicReference

import scala.annotation.nowarn
import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal

import com.ewoodbury.scarlet.core.internal.{DecimalRules, EngineConfig, QueryOptionsAccess}
import com.ewoodbury.scarlet.core.{QueryOptions, ScarletResourceException}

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
 * The bytes are written to `<id>.<pid>.tmp`, then moved into `<id>.<pid>.spill` with an atomic
 * move. `maxFiles` and `maxBytes` are exclusive upper bounds on the files this store has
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
 * [[sweep]] removes every `*.tmp` file and every spill file whose pid fails `pidIsAlive`, or
 * belongs to a process that started after the file was written. The constructor runs that sweep
 * before the first write, so opening a store drops temp files and files left by a dead process.
 *
 * [[SpillStore.withSpill]] and [[close]] delete the files this store published. Both run on
 * success, on failure, and when the body is cancelled.
 * [[com.ewoodbury.scarlet.columnar.SpillStore.releaseJob]] closes leftover stores opened while
 * [[com.ewoodbury.scarlet.core.internal.JobScope]] was bound to that job, so a job that skips
 * `withSpill` still drops its files.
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
    sharedBudget: Option[com.ewoodbury.scarlet.core.internal.SpillBudget],
) extends AutoCloseable:

  private val published = new AtomicReference(Vector.empty[SpillStore.Stored])
  private val closed = new java.util.concurrent.atomic.AtomicBoolean(false)
  private val scratch = new SpillCodec.Scratch

  require(maxFiles > 0, s"maxFiles must be > 0, got $maxFiles")
  require(maxBytes > 0L, s"maxBytes must be > 0, got $maxBytes")

  private val process: SpillProcessFolders.Entry =
    SpillStore.naming(directory) {
      SpillStore.createPrivate(directory)
      SpillProcessFolders.retain(directory)
    }

  private val workDirectory: Path = process.directory

  locally {
    try
      SpillStore.naming(directory)(sweep(SpillStore.processAlive))
      SpillJobs.register(this)
    catch
      case NonFatal(thrown) =>
        SpillProcessFolders.release(process)
        throw thrown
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
    writing {
      if (closed.get()) then throw new IllegalStateException("spill store is closed")
      tags.foreach { tag =>
        SpillLayout.check(tag, SpillLayout.Version)
      }
      val records = published.get
      checkFileCap(records)
      val (temporary, destination) = temporaryPaths()
      val channel =
        try SpillStore.openPrivateTemporary(temporary)
        catch
          case thrown: Throwable =>
            val _ = Files.deleteIfExists(temporary)
            throw thrown
      try SpillCodec.writeChannel(channel, tags, scratch)(emit)
      catch
        case thrown: Throwable =>
          discard(channel, temporary)
          throw thrown
      try channel.close()
      catch
        case thrown: Throwable =>
          val _ = Files.deleteIfExists(temporary)
          throw thrown
      val size = Files.size(temporary)
      try
        checkByteCap(records, size)
        reserveShared(size)
      catch
        case thrown: Throwable =>
          val _ = Files.deleteIfExists(temporary)
          throw thrown
      try Files.move(temporary, destination, StandardCopyOption.ATOMIC_MOVE)
      catch
        case thrown: Throwable =>
          val _ = Files.deleteIfExists(temporary)
          releaseShared(size)
          throw thrown
      try
        val _ = published.updateAndGet(current => current :+ SpillStore.Stored(destination, size))
      catch
        case thrown: Throwable =>
          try
            val _ = Files.deleteIfExists(destination)
          catch case _: IOException => ()
          releaseShared(size)
          throw thrown
      SpillPublish.note(size)
      new SpillFile(destination, tags, forget)
    }

  private def writing[A](body: => A): A = SpillStore.naming(directory)(synchronized(body))

  private def temporaryPaths(): (Path, Path) =
    val pid = ProcessHandle.current().pid
    val id = UUID.randomUUID.toString
    (workDirectory.resolve(s"$id.$pid.tmp"), workDirectory.resolve(s"$id.$pid.spill"))

  private def discard(channel: FileChannel, temporary: Path): Unit =
    try channel.close()
    catch case NonFatal(_) => ()
    val _ = Files.deleteIfExists(temporary)

  private def checkFileCap(records: Vector[SpillStore.Stored]): Unit =
    if (records.length + 1 >= maxFiles) then
      throw new IllegalStateException(s"spill maxFiles cap is $maxFiles")

  private def checkByteCap(records: Vector[SpillStore.Stored], size: Long): Unit =
    val used = records.foldLeft(0L)((total, record) => total + record.bytes)
    val over =
      if sharedBudget.isEmpty then used >= maxBytes || size >= maxBytes - used
      else used > maxBytes || size > maxBytes - used
    if over then
      throw com.ewoodbury.scarlet.core.internal.SpillLimitExceededException.maxBytes(
        maxBytes,
        math.min(Long.MaxValue, used + math.max(size, 0L)),
      )

  private def reserveShared(bytes: Long): Unit =
    sharedBudget.foreach { budget =>
      if !budget.reserve(bytes) then
        throw com.ewoodbury.scarlet.core.internal.SpillLimitExceededException.maxBytes(
          budget.maxBytes,
          budget.usedBytes,
        )
    }

  private def releaseShared(bytes: Long): Unit =
    sharedBudget.foreach(_.release(bytes))

  /** Drops one published file and frees its share of the caps. */
  private def forget(location: Path): Unit =
    // A disk can take a while for this, and the writers of all other files wait for the lock.
    // A failed delete keeps the record, so `close` can retry and the caps still count the bytes.
    val _ = Files.deleteIfExists(location)
    synchronized {
      published.get.find(_.path == location).foreach { record =>
        val _ = published.updateAndGet(current => current.filterNot(_.path == location))
        releaseShared(record.bytes)
      }
    }

  /**
   * Deletes temp files and spill files whose process is gone. The constructor calls this with the
   * operating system's liveness check before any write.
   */
  def sweep(pidIsAlive: Long => Boolean): Unit = synchronized {
    SpillProcessFolders.sweepFree(directory, workDirectory)
    val removed = SpillStore.listFiles(directory).filter { path =>
      Files.isRegularFile(path) &&
      SpillStore.pidOf(path.getFileName.toString).exists { pid =>
        !pidIsAlive(pid) || SpillStore.startedAfter(pid, path)
      }
    }
    // A temp file belongs to the process in its name; a live writer keeps it.
    val gone = removed.filter { path =>
      try
        val _ = Files.deleteIfExists(path)
        true
      catch case NonFatal(_) => false
    }.toSet
    val before = published.get
    val _ =
      published.updateAndGet(current => current.filterNot(record => gone.contains(record.path)))
    before
      .filter(record => gone.contains(record.path))
      .foreach(record => releaseShared(record.bytes))
  }

  /** Deletes every file this store has published. A second call is a no-op. */

  /**
   * Opens a spill file that can be written one batch at a time and published with
   * [[SpillWriter.finish]]. An unused writer should be aborted so the temp file is removed.
   */
  // Cleanup must close the channel and delete the temp file even on OOM before rethrowing.
  def openWriter(schema: IndexedSeq[LogicalType]): SpillWriter =
    openTagged(schema.map(SpillLayout.tag).toVector)

  /** [[openWriter]] for a file that keeps text as the bytes it is held in. */
  def openPacked(schema: IndexedSeq[LogicalType]): SpillWriter =
    openTagged(schema.map {
      case LogicalType.Utf8Dict => SpillLayout.PackedTextTag
      case other => SpillLayout.tag(other)
    }.toVector)

  @nowarn("id=E235")
  private def openTagged(tags: Vector[Int]): SpillWriter =
    writing {
      if (closed.get()) then throw new IllegalStateException("spill store is closed")
      tags.foreach { tag =>
        SpillLayout.check(tag, SpillLayout.Version)
      }
      val (temporary, destination) = temporaryPaths()
      val channel =
        try SpillStore.openPrivateTemporary(temporary)
        catch
          case thrown: Throwable =>
            val _ = Files.deleteIfExists(temporary)
            throw thrown
      try
        val inner = SpillCodec.begin(channel, tags, scratch)
        val writer = new SpillWriter(this, inner, channel, temporary, destination)
        pendingAdd(writer)
        writer
      catch
        case thrown: Throwable =>
          discard(channel, temporary)
          throw thrown
    }

  private val pending = new AtomicReference(Vector.empty[SpillWriter])

  // Bytes in files that are still being written.
  private val unpublished = new java.util.concurrent.atomic.AtomicLong(0L)

  /** Counts bytes that an open writer wrote, and refuses them past the cap. */
  // Refund the bytes even on Error before rethrowing, so the cap stays exact.
  @nowarn("id=E235")
  private[columnar] def wrote(bytes: Long): Unit = synchronized {
    if bytes > 0L then
      val records = published.get
      val open = unpublished.addAndGet(bytes)
      try
        checkByteCap(records, open)
        reserveShared(bytes)
      catch
        case thrown: Throwable =>
          val _ = unpublished.addAndGet(-bytes)
          throw thrown
    else if bytes < 0L then
      val released = -bytes
      val _ = unpublished.addAndGet(-released)
      releaseShared(released)
  }

  private def pendingAdd(writer: SpillWriter): Unit =
    val _ = pending.updateAndGet(_ :+ writer)

  private[columnar] def pendingRemove(writer: SpillWriter): Unit =
    val _ = pending.updateAndGet(_.filterNot(w => w eq writer))

  private[columnar] def publishFinished(
      destination: Path,
      tags: Vector[Int],
      size: Long,
      counted: Long,
  ): SpillFile =
    synchronized {
      if (closed.get()) then throw new IllegalStateException("spill store is closed")
      val records = published.get
      checkFileCap(records)
      checkByteCap(records, size)
      // The writer already holds `counted` bytes. Giving them back first would let another query
      // take the room of a file that is written.
      reserveShared(size - counted)
      val _ = unpublished.addAndGet(-counted)
      val _ = published.updateAndGet(current => current :+ SpillStore.Stored(destination, size))
      SpillPublish.note(size)
      new SpillFile(destination, tags, forget)
    }

  def close(): Unit =
    SpillJobs.unregister(this)
    // From here on no writer opens and no file is published, so nothing is missed.
    val (writers, records, firstClose) = synchronized {
      val first = closed.compareAndSet(false, true)
      (
        pending.getAndSet(Vector.empty[SpillWriter]),
        published.getAndSet(Vector.empty[SpillStore.Stored]),
        first,
      )
    }
    // One file that cannot be deleted must not keep the others.
    writers.foreach { writer =>
      try writer.abort()
      catch case NonFatal(_) => ()
    }
    records.foreach { record =>
      try
        val _ = Files.deleteIfExists(record.path)
      catch case NonFatal(_) => ()
      finally releaseShared(record.bytes)
    }
    if firstClose then SpillProcessFolders.release(process)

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
  private[columnar] def fileAttributes: Seq[FileAttribute[java.util.Set[PosixFilePermission]]] =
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

  /**
   * Runs `body` and says what failed when the disk does. The system's own message is often only a
   * path, or does not say that this is about spilling.
   */
  private[columnar] def naming[A](directory: Path)(body: => A): A =
    try body
    catch
      case failed: (SpillFailure | ClosedChannelException) =>
        // Said already, or the thread was interrupted.
        throw failed
      case failed: IOException =>
        throw new SpillFailure(SpillFailure.message(directory, failed), failed)

  /** Opens `temporary` `CREATE_NEW` for writing; `rw-------` at creation on POSIX. */
  private[columnar] def openPrivateTemporary(temporary: Path): FileChannel =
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
  def open(conf: EngineConfig): SpillStore =
    val options = QueryOptions.current
    new SpillStore(
      directory(conf),
      QueryOptionsAccess.spillMaxFiles(options).getOrElse(conf.spillMaxFiles),
      QueryOptionsAccess.spillMaxBytes(options).getOrElse(conf.spillMaxBytes),
      conf.spillBudget,
    )

  def open(directory: Path, maxFiles: Int, maxBytes: Long): SpillStore =
    val options = QueryOptions.current
    new SpillStore(
      directory,
      QueryOptionsAccess.spillMaxFiles(options).getOrElse(maxFiles),
      QueryOptionsAccess.spillMaxBytes(options).getOrElse(maxBytes),
      None,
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

  /**
   * Opens a store for `conf`, including its shared budget when it has one, and closes it after.
   */
  def withSpill[A](conf: EngineConfig)(body: SpillStore => A): A =
    val store = open(conf)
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

  /**
   * Whether the process that has `pid` now started after `path` was last written, so that another
   * one with the same pid wrote it. In a container the first process has the same pid every time.
   */
  private[columnar] def startedAfter(pid: Long, path: Path): Boolean =
    try
      val written = Files.getLastModifiedTime(path).toInstant
      val started = ProcessHandle.of(pid).flatMap(_.info.startInstant)
      started.isPresent && written.plusSeconds(ClockSlack).isBefore(started.get)
    catch case _: IOException => false

  /** Seconds that the start of a process and the time of a file may be apart in error. */
  private val ClockSlack = 5L

  /** The pid in the name of a file that a store wrote. */
  private def pidOf(name: String): Option[Long] =
    val digits =
      if (name.endsWith(".tmp")) then
        val trimmed = name.dropRight(4)
        trimmed.lastIndexOf('.') match
          case at if at >= 0 => Some(trimmed.substring(at + 1))
          case _ => None
      else
        name match
          case FinalName(_, found) => Some(found)
          case _ => None
    // A file without a parseable pid cannot be attributed; leave it for a human.
    digits.flatMap(parsePid)

  private def parsePid(digits: String): Option[Long] =
    if (digits.length > 19) then None
    else
      try Some(java.lang.Long.parseLong(digits))
      catch case _: NumberFormatException => None

  /** Lists the files under a spill root, excluding process lock files. Tests use this. */
  private[scarlet] def listForTest(directory: Path): Vector[Path] =
    if !Files.isDirectory(directory) then Vector.empty[Path]
    else
      listFiles(directory)
        .flatMap { path =>
          if Files.isDirectory(path) then listForTest(path)
          else if path.getFileName.toString != SpillProcessFolders.LockName then Vector(path)
          else Vector.empty[Path]
        }
        .sortBy(_.toString)

  private def listFiles(directory: Path): Vector[Path] =
    if (!Files.isDirectory(directory)) then Vector.empty
    else
      try
        val stream = Files.newDirectoryStream(directory)
        try stream.iterator().asScala.toVector
        finally stream.close()
      catch
        case _: java.nio.file.NoSuchFileException => Vector.empty[Path]
        case _: java.nio.file.NotDirectoryException => Vector.empty[Path]

/** Advice shared by spill failures so the public message names the folder and the fix. */
private[scarlet] object SpillFailure:
  def message(directory: Path, failed: Throwable): String =
    s"cannot use spill folder $directory: $failed. Check that the spill folder is writable " +
      "and has free space, or choose another folder with SpillOptions.directory / " +
      "EngineOptions.spill, or disable spilling with EngineOptions(spill = None) or " +
      "-Dscarlet.spill=false."

/**
 * The disk refused to take a spill file. It is still an `IOException` for a host that already
 * catches one, but also a public [[ScarletResourceException]] and is never retried.
 */
private[scarlet] final class SpillFailure(message: String, cause: IOException)
    extends IOException(message, cause)
    with ScarletResourceException

/**
 * A spill file that cannot be opened or read because its folder or the file disappeared or is not
 * readable. Kept an `IllegalArgumentException` for the existing spill reader contract, and a
 * [[ScarletResourceException]] so a public caller can catch the resource failure by name.
 */
private[scarlet] final class SpillFileFailure(message: String, cause: Throwable)
    extends IllegalArgumentException(message, cause)
    with ScarletResourceException

private[scarlet] object SpillFileFailure:
  def unreadable(location: Path, cause: Throwable): SpillFileFailure =
    val why =
      if Files.isRegularFile(location) then s"cannot read spill file $location: $cause"
      else s"spill file is missing: $location"
    new SpillFileFailure(
      s"$why. The spill folder may have been removed or is not readable; check that the spill " +
        "folder exists and is writable, or turn spilling off with EngineOptions(spill = None).",
      cause,
    )

/** One published spill file. [[read]] and [[batches]] check checksums before they return rows. */
private[scarlet] final class SpillFile private[columnar] (
    val location: Path,
    tags: Vector[Int],
    release: Path => Unit,
):

  def read(): Vector[ColumnBatch] =
    val all = batches()
    try all.toVector
    finally all.close()

  /**
   * Batches in file order, one at a time. The footer CRC is checked before this returns the first
   * batch. Each batch CRC is checked before that batch is returned. The channel closes when the
   * iterator is exhausted, when a checksum fails, and when `AutoCloseable.close` runs.
   */
  def batches(): Iterator[ColumnBatch] & AutoCloseable =
    val inner =
      try SpillCodec.batches(location, Some(tags))
      catch
        case missing: IllegalArgumentException if !Files.isRegularFile(location) =>
          throw SpillFileFailure.unreadable(location, missing)
        case failed: IOException =>
          throw SpillFileFailure.unreadable(location, failed)
    new Iterator[ColumnBatch] with AutoCloseable:
      def hasNext: Boolean =
        try inner.hasNext
        catch case failed: IOException => throw SpillFileFailure.unreadable(location, failed)
      def next(): ColumnBatch =
        try inner.next()
        catch case failed: IOException => throw SpillFileFailure.unreadable(location, failed)
      def close(): Unit = inner.close()

  def delete(): Unit =
    try release(location)
    catch
      case failed: IOException =>
        throw SpillFileFailure(
          s"cannot delete spill file $location: $failed. Check that the spill folder is writable, " +
            "or turn spilling off with EngineOptions(spill = None).",
          failed,
        )

  /** Bytes on disk. */
  def size: Long =
    try Files.size(location)
    catch case failed: IOException => throw SpillFileFailure.unreadable(location, failed)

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

  /**
   * Text as it is held: a form, then for form 0 the dictionary of [[Utf8Tag]], else the entry
   * count, where each entry starts, and all UTF-8 bytes. Form 2 means that every byte is ASCII.
   */
  val PackedTextTag: Int = 14

  /**
   * A struct, list or map. Each batch says which: validity, then 0 for a struct with the count and
   * the names of its fields, 1 for a list or 2 for a map with `length + 1` offsets. The tag and
   * the payload of each child follow.
   */
  val NestedTag: Int = 15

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
    case LogicalType.Nested(_) => NestedTag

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
        case PackedTextTag if version >= BinaryVersion => LogicalType.Utf8Dict
        case Float64Tag if version >= FloatVersion => LogicalType.Float64
        case Float32Tag if version >= FloatVersion => LogicalType.Float32
        case BoolTag if version >= FloatVersion => LogicalType.Bool
        case DateTag if version >= TemporalVersion => LogicalType.Date
        case TimestampTag if version >= TemporalVersion => LogicalType.Timestamp
        case TimeTag if version >= TemporalVersion => LogicalType.Time
        case BinaryTag if version >= BinaryVersion => LogicalType.Binary
        case UuidTag if version >= BinaryVersion => LogicalType.Uuid
        case other => throw new IllegalArgumentException(s"unknown spill column tag $other")

  /** Fails when a file of `version` cannot have a column of `tag`. */
  def check(tag: Int, version: Int): Unit =
    if tag != NestedTag || version < BinaryVersion then
      val _ = logicalType(tag, version)

  /** Whether a column of `tag` can hold values of `held`. */
  def holds(tag: Int, held: LogicalType): Boolean = held match
    case LogicalType.Nested(_) => tag == NestedTag
    case _ => tag != NestedTag && logicalType(tag, Version) == held

  def accepts(version: Int): Boolean =
    version == 2 || version == FloatVersion || version == DecimalVersion ||
      version == TemporalVersion || version == Version
