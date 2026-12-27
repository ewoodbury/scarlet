package com.ewoodbury.scarlet.io.internal

import java.io.{BufferedWriter, OutputStream, OutputStreamWriter}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}

/** Shared UTF-8 output opening for the CSV and NDJSON writers. */
private[io] object TextOutput:

  /** A buffered UTF-8 writer over `out`; the caller owns `out`. */
  def buffered(out: OutputStream): BufferedWriter =
    new BufferedWriter(new OutputStreamWriter(out, StandardCharsets.UTF_8))

  /** Opens `path`, writes through `use`, and closes the stream. */
  def withPath(path: Path)(use: OutputStream => Unit): Unit =
    val out = Files.newOutputStream(path)
    try use(out)
    finally out.close()
