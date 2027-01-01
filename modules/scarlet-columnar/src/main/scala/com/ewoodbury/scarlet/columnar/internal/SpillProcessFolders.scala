package com.ewoodbury.scarlet.columnar.internal

import java.nio.channels.{FileChannel, FileLock, OverlappingFileLockException}
import java.nio.file.{Files, Path, StandardCopyOption}
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger

import scala.annotation.nowarn
import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal

/**
 * One locked subfolder per live process under a spill root. Two containers can both be pid 1, so
 * the folder name also carries a random id and a file lock: a folder is swept only when that lock
 * is free. The lock is held while any store of this process is open on the root; nested stores in
 * the same process share the folder and its count. Normal close removes the folder when the last
 * store leaves; a killed process leaves the folder and the OS releases the lock, so the next store
 * sweeps it.
 */
private[columnar] object SpillProcessFolders:

  val LockName: String = ".lock"

  final class Entry private[SpillProcessFolders] (
      val root: Path,
      val directory: Path,
      val lockFile: Path,
      val channel: FileChannel,
      val lock: FileLock,
  ):
    private[SpillProcessFolders] val users = new AtomicInteger(0)

  private val active = new ConcurrentHashMap[Path, Entry]()
  private val guard = new Object

  def retain(root: Path): Entry =
    guard.synchronized {
      // One folder on disk is one key, also when it is reached through a link.
      val key = root.toRealPath()
      val existing = active.get(key)
      if existing != null then
        val _ = existing.users.incrementAndGet()
        existing
      else
        val created = create(key)
        active.put(key, created)
        val _ = created.users.incrementAndGet()
        created
    }

  def release(entry: Entry): Unit =
    val last = guard.synchronized {
      val left = entry.users.decrementAndGet()
      if left <= 0 then
        val _ = active.remove(entry.root, entry)
        true
      else false
    }
    if last then closeAndDelete(entry)

  /** Sweeps every other process folder under `root` whose lock can be taken. */
  def sweepFree(root: Path, own: Path): Unit =
    listFiles(root).foreach { path =>
      val name = path.getFileName.toString
      if Files.isDirectory(path) && name != own.getFileName.toString then
        if name.startsWith("proc-") && !ofThisProcess(path, name) then sweepOne(path)
        else if name.startsWith(".creating-") then
          if Files.exists(path.resolve(LockName)) then sweepOne(path)
          else if abandoned(path) then quietly(deleteTree(path))
    }

  /**
   * True for a folder that this process made, maybe through another class loader. Its lock must
   * not even be opened: closing any channel of a file can release the locks of the whole process
   * on it.
   */
  private def ofThisProcess(folder: Path, name: String): Boolean =
    val pid = ProcessHandle.current().pid
    name.startsWith(s"proc-$pid-") && !SpillStore.startedAfter(pid, folder)

  /** A folder is renamed right after it is made, so an old one lost its process. */
  private def abandoned(folder: Path): Boolean =
    try
      val age = System.currentTimeMillis() - Files.getLastModifiedTime(folder).toMillis
      age > AbandonedMillis
    catch case NonFatal(_) => false

  private val AbandonedMillis = 60L * 60L * 1000L

  private def quietly(body: => Unit): Unit =
    try body
    catch case NonFatal(_) => ()

  // Clean up the temporary/destination folders even on Error before rethrowing.
  @nowarn("id=E235")
  private def create(root: Path): Entry =
    val id = UUID.randomUUID.toString
    val temporary = root.resolve(s".creating-$id")
    val lockFile = temporary.resolve(LockName)
    val directory = root.resolve(s"proc-${ProcessHandle.current().pid}-$id")
    SpillStore.createPrivate(temporary)
    val opened = SpillStore.openPrivateTemporary(lockFile)
    try
      val held =
        try opened.lock()
        catch
          case thrown: Throwable =>
            try opened.close()
            catch case NonFatal(_) => ()
            deleteTree(temporary)
            throw thrown
      try
        val _ = Files.move(temporary, directory, StandardCopyOption.ATOMIC_MOVE)
        new Entry(root, directory, directory.resolve(LockName), opened, held)
      catch
        case thrown: Throwable =>
          try held.release()
          catch case NonFatal(_) => ()
          try opened.close()
          catch case NonFatal(_) => ()
          deleteTree(temporary)
          deleteTree(directory)
          throw thrown
    catch
      case thrown: Throwable =>
        try opened.close()
        catch case NonFatal(_) => ()
        deleteTree(temporary)
        throw thrown

  private def closeAndDelete(entry: Entry): Unit =
    try if entry.lock.isValid then entry.lock.release()
    catch case NonFatal(_) => ()
    try entry.channel.close()
    catch case NonFatal(_) => ()
      // A query that has its answer must not fail because a file could not be deleted.
    quietly {
      val _ = Files.deleteIfExists(entry.lockFile)
      val _ = Files.deleteIfExists(entry.directory)
    }

  private def sweepOne(folder: Path): Unit =
    val lockFile = folder.resolve(LockName)
    if Files.exists(lockFile) then
      try
        val channel = FileChannel.open(lockFile, java.nio.file.StandardOpenOption.WRITE)
        try
          val acquired: Option[FileLock] =
            try Option(channel.tryLock())
            catch case _: OverlappingFileLockException => None
          acquired.foreach { held =>
            try
              deleteContents(folder, skip = lockFile)
              try held.release()
              catch case NonFatal(_) => ()
            finally channel.close()
            val _ = Files.deleteIfExists(lockFile)
            val _ = Files.deleteIfExists(folder)
          }
        finally channel.close()
      catch
        case NonFatal(_) => ()
    // A live folder always has its lock file, so this one was closed and could not be emptied.
    else quietly(deleteTree(folder))

  private def deleteContents(folder: Path, skip: Path): Unit =
    listFiles(folder).foreach { path =>
      if Files.isRegularFile(path) && path != skip then
        try
          val _ = Files.deleteIfExists(path)
        catch case NonFatal(_) => ()
    }

  private def deleteTree(folder: Path): Unit =
    if Files.isDirectory(folder) then
      deleteContents(folder, skip = folder.resolve(LockName))
      val _ = Files.deleteIfExists(folder.resolve(LockName))
      val _ = Files.deleteIfExists(folder)

  private def listFiles(directory: Path): Vector[Path] =
    if !Files.isDirectory(directory) then Vector.empty
    else
      try
        val stream = Files.newDirectoryStream(directory)
        try stream.iterator().asScala.toVector
        finally stream.close()
      catch
        case _: java.nio.file.NoSuchFileException => Vector.empty[Path]
        case _: java.nio.file.NotDirectoryException => Vector.empty[Path]
