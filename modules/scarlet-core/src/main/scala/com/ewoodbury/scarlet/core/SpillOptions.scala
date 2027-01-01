package com.ewoodbury.scarlet.core

import java.nio.file.Path

import com.ewoodbury.scarlet.core.internal.Check.require

/**
 * Public spilling settings for a new engine. `maxBytes` is the most disk space all queries of the
 * engine may use at once; it must be positive. `directory` is where spill files go, made when
 * missing; the default is `java.io.tmpdir/scarlet-spill`.
 */
final case class SpillOptions(
    maxBytes: Long,
    directory: Path = SpillOptions.defaultDirectory,
):
  require(maxBytes > 0L, s"maxBytes must be > 0, got $maxBytes")
  require(
    Option(directory).isDefined,
    "directory must not be null",
  )

object SpillOptions:

  /** `java.io.tmpdir/scarlet-spill`, the same default as the internal spill store. */
  def defaultDirectory: Path =
    Path.of(System.getProperty("java.io.tmpdir"), "scarlet-spill")
