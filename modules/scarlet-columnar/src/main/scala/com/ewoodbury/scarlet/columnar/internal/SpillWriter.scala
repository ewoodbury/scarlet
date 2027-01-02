package com.ewoodbury.scarlet.columnar.internal

import java.nio.channels.FileChannel
import java.nio.file.{Files, Path, StandardCopyOption}

import scala.annotation.nowarn
import scala.util.control.NonFatal

/**
 * Incremental writer for one spill file. [[write]] appends a batch; [[finish]] publishes the file
 * and returns it when at least one batch was written. [[abort]] drops the temp file. [[close]]
 * aborts an unfinished writer.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] final class SpillWriter private[columnar] (
    store: SpillStore,
    inner: SpillCodec.Writer,
    channel: FileChannel,
    temporary: Path,
    destination: Path,
) extends AutoCloseable:

  private var batches = 0
  private var counted = 0L
  private var rows = 0
  private var finished = false
  private var aborted = false

  def write(batch: ColumnBatch): Unit =
    require(!finished && !aborted, "spill writer is closed")
    SpillStore.naming(store.directory)(inner.write(batch))
    val size = channel.position()
    val fresh = size - counted
    store.wrote(fresh)
    counted = size
    batches += 1
    rows += batch.length

  def rowCount: Int = rows

  def finish(): Option[SpillFile] = SpillStore.naming(store.directory)(published())

  @nowarn("id=E235") // Must clean up temp/destination files even on OOM before rethrowing.
  private def published(): Option[SpillFile] =
    require(!finished && !aborted, "spill writer is closed")
    store.pendingRemove(this)
    if batches == 0 then
      abort()
      None
    else
      try
        inner.finish()
        channel.close()
        val size = Files.size(temporary)
        try Files.move(temporary, destination, StandardCopyOption.ATOMIC_MOVE)
        catch
          case thrown: Throwable =>
            val _ = Files.deleteIfExists(temporary)
            throw thrown
        val file =
          try store.publishFinished(destination, inner.tags, size, counted)
          catch
            case thrown: Throwable =>
              val _ = Files.deleteIfExists(destination)
              throw thrown
        counted = 0L
        finished = true
        Some(file)
      catch
        case thrown: Throwable =>
          abortQuietly()
          throw thrown

  def abort(): Unit =
    if !finished && !aborted then
      store.pendingRemove(this)
      abortQuietly()

  def close(): Unit =
    if !finished && !aborted then abort()

  private def uncount(): Unit =
    store.wrote(-counted)
    counted = 0L

  private def abortQuietly(): Unit =
    aborted = true
    uncount()
    try inner.close()
    catch case NonFatal(_) => ()
    try channel.close()
    catch case NonFatal(_) => ()
    val _ = Files.deleteIfExists(temporary)
