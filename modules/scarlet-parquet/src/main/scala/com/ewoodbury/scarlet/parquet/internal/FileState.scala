package com.ewoodbury.scarlet.parquet.internal

import java.io.IOException
import java.nio.file.attribute.FileTime
import java.nio.file.{Files, Path}

import scala.jdk.CollectionConverters.*

/**
 * What the file system says about one state of a file: its device, its number, its size, and the
 * times when its content and its entry last changed. A program can set the first time back, and
 * not the second.
 */
private[parquet] final case class FileState private (
    attributes: java.util.Map[String, AnyRef],
    changedMillis: Long,
):

  /**
   * Whether a later change must show. A clock has steps, so two changes shortly after each other
   * can have the same time, and a file that changed just now is not settled.
   */
  def settled(nowMillis: Long): Boolean = nowMillis - changedMillis > FileState.SettleMillis

private[parquet] object FileState:

  /** Longer than one step of the clock of any common file system. */
  private[parquet] val SettleMillis = 3000L

  private val Wanted = "unix:dev,ino,size,lastModifiedTime,ctime"

  /** `None` when the file system does not have these attributes, or the file cannot be found. */
  def of(path: Path): Option[FileState] =
    if !path.getFileSystem.supportedFileAttributeViews.contains("unix") then None
    else
      try
        val found = Files.readAttributes(path, Wanted)
        val changed = found.values.asScala.foldLeft(0L) {
          case (latest, time: FileTime) => math.max(latest, time.toMillis)
          case (latest, _) => latest
        }
        Some(FileState(found, changed))
      catch case _: IOException => None
