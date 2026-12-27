package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Paths}

/**
 * Peak resident set size from the kernel's `VmHWM` in `/proc/<pid>/status`.
 *
 * `VmHWM` is the process peak in KiB and never decreases, so a value sampled after a query is
 * the running process peak at that point. Returns `None` where `/proc` is unavailable (non-Linux
 * hosts) or the line is absent, rather than estimating.
 */
object PeakRss:

  /** Parses the `VmHWM` line of a `/proc/<pid>/status` dump, in KiB. */
  def parse(text: String): Option[Long] =
    text.linesIterator
      .find(_.startsWith("VmHWM:"))
      .flatMap { line =>
        line
          .split("\\s+")
          .drop(1)
          .headOption
          .flatMap(value => scala.util.Try(value.toLong).toOption)
      }

  /** The `VmHWM` of `pid` in KiB, or `None` where `/proc` cannot be read. */
  def peakKb(pid: Long = ProcessHandle.current().pid()): Option[Long] =
    scala.util.Try(Files.readString(Paths.get(s"/proc/$pid/status"))).toOption.flatMap(parse)
