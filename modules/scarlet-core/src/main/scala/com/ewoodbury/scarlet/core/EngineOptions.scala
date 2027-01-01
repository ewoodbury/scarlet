package com.ewoodbury.scarlet.core

import java.nio.file.{Files, Path}
import java.util.Locale

import com.ewoodbury.scarlet.core.internal.Check

/**
 * Settings for a new `ScarletEngine`. `threads` is the number of worker threads the engine owns, 1
 * or more; the default stays 4, as before. `spill` is `Some(...)` to turn spilling on with that
 * shared disk cap and folder, or `None` to keep spilling off. The default is a shared cap of a
 * quarter of the free space in the temp directory, between 256 MiB and 8 GiB, so spilling is on
 * unless it is turned off. `-Dscarlet.spill=false` turns that default off for the whole process;
 * an engine that names its own `SpillOptions` still spills.
 */
final case class EngineOptions(
    threads: Int = 4,
    spill: Option[SpillOptions] = EngineOptions.defaultSpill,
):
  Check.require(threads >= 1, s"threads must be >= 1, got $threads")

object EngineOptions:

  /** The default spill settings: a quarter of the temp directory's free space, capped. */
  private[scarlet] def defaultSpill: Option[SpillOptions] =
    Option(System.getProperty(SpillProperty)).map(_.trim.toLowerCase(Locale.ROOT)) match
      case Some("false") => None
      case None | Some("true") => Some(SpillOptions(defaultCap))
      case Some(other) =>
        throw new IllegalArgumentException(
          s"system property $SpillProperty must be true or false, got $other",
        )

  /** False keeps every engine that does not name its own [[SpillOptions]] off the disk. */
  private[scarlet] val SpillProperty = "scarlet.spill"

  private def defaultCap: Long =
    try
      val free =
        Files.getFileStore(Path.of(System.getProperty("java.io.tmpdir"))).getUsableSpace
      math.min(math.max(free / 4L, 256L * 1024L * 1024L), 8L * 1024L * 1024L * 1024L)
    catch case _: Exception => 1024L * 1024L * 1024L
