package com.ewoodbury.scarlet.execution

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths, StandardOpenOption}

import scala.jdk.CollectionConverters.*

/**
 * Resumable, deterministic sweep over a seed range, toward the 1,000,000 cases of assignment
 * 1423. Each seed is run once through [[CorrectnessSearch.runSeed]] and appended as one
 * tab-separated line to a checkpoint file:
 *
 * {{{
 * seed shape status rows millis allowlisted detail
 * }}}
 *
 * A later run with the same checkpoint skips seeds already recorded, so a sweep can be
 * interrupted and continued in larger batches outside CI. The summary counts every line in
 * the checkpoint by shape and status.
 *
 * {{{
 * sbt -J-Xmx4g "scarlet-tests/Test/runMain com.ewoodbury.scarlet.execution.CorrectnessSweep 1 100 /tmp/opencode/correctness-1423.tsv"
 * }}}
 *
 * Exit 0 when no recorded result fails. Exit 2 when any result is a wrong answer, else 1
 * when any other result fails. Exit 3 is a bad argument.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
object CorrectnessSweep:

  def main(args: Array[String]): Unit =
    val code = args match
      case Array(from, until, checkpoint) =>
        try sweep(from.toLong, until.toLong, Paths.get(checkpoint))
        catch case _: NumberFormatException => 3
      case _ =>
        Console.err.println(
          "usage: CorrectnessSweep <from> <until> <checkpoint-file>",
        )
        3
    sys.exit(code)

  def sweep(from: Long, until: Long, checkpoint: Path): Int =
    val done = readDone(checkpoint)
    var code = 0
    var seed = from
    while seed <= until do
      if !done.contains(seed) then
        val result = CorrectnessSearch.runSeed(seed)
        append(checkpoint, result)
        if result.status == CorrectnessSearch.Status.Wrong then code = 2
        else if CorrectnessSearch.isFailure(result) && code == 0 then code = 1
      seed += 1
    printSummary(checkpoint)
    code

  /** Seeds already recorded in the checkpoint, in any order. */
  def readDone(checkpoint: Path): Set[Long] =
    if !Files.exists(checkpoint) then Set.empty
    else
      Files.readAllLines(checkpoint, StandardCharsets.UTF_8).asScala.toVector.flatMap { line =>
        line.split("\t", -1).headOption.flatMap(text => scala.util.Try(text.toLong).toOption)
      }.toSet

  private def append(checkpoint: Path, result: CorrectnessSearch.Result): Unit =
    val detail = result.detail.replace('\t', ' ').replace('\n', ' ').replace('\r', ' ')
    val line =
      s"${result.seed}\t${result.shape}\t${result.status}\t${result.rows}\t${result.millis}\t" +
        s"${result.allowlisted}\t$detail\n"
    Files.writeString(
      checkpoint,
      line,
      StandardOpenOption.CREATE,
      StandardOpenOption.APPEND,
    )

  private def printSummary(checkpoint: Path): Unit =
    val lines =
      if Files.exists(checkpoint) then
        Files.readAllLines(checkpoint, StandardCharsets.UTF_8).asScala.toVector
      else Vector.empty[String]
    println(s"SWEEP completed=${lines.length} checkpoint=$checkpoint")
    summarize(lines).foreach { case (shape, status, count) =>
      println(s"SWEEP $shape $status $count")
    }

  /** Counts by (shape, status), sorted by shape then status. */
  def summarize(lines: Vector[String]): Vector[(String, String, Int)] =
    val counts = lines.foldLeft(Map.empty[(String, String), Int]) { (acc, line) =>
      val fields = line.split("\t", -1)
      if fields.length >= 3 && fields.headOption.exists(_.nonEmpty) then
        val key = (fields(1), fields(2))
        acc.updated(key, acc.getOrElse(key, 0) + 1)
      else acc
    }
    counts.toVector
      .map { case ((shape, status), count) => (shape, status, count) }
      .sortBy { case (shape, status, _) => (shape, status) }
