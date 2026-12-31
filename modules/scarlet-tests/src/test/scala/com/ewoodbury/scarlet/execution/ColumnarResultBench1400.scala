package com.ewoodbury.scarlet.execution

import java.lang.management.ManagementFactory
import java.nio.file.Path

import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.*

/**
 * Local timing of `collectColumns` for the columnar result path. Not a cluster benchmark.
 *
 * Run with
 * `sbt "scarlet-tests/Test/runMain com.ewoodbury.scarlet.execution.ColumnarResultBench1400"`.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Var",
    "org.wartremover.warts.Null",
    "org.wartremover.warts.AsInstanceOf",
  ),
)
object ColumnarResultBench1400:

  private val Sizes = Array(0, 63, 64, 65, 8192, 8193)
  private val Warmup = 2
  private val Rounds = 5

  def main(args: Array[String]): Unit =
    println(
      "jvm " + System.getProperty("java.version") + " " + System.getProperty("java.vm.name"),
    )
    println(
      "os " + System.getProperty("os.name") + " " + System.getProperty("os.arch") +
        " processors " + Runtime.getRuntime.availableProcessors(),
    )
    println("args " + args.length)
    Sizes.foreach { size =>
      report("dense", size, dense(size))
      report("nullable", size, nullable(size))
      report("text", size, text(size))
      report("outer-left", size, outerLeft(size))
      report("repeated", size, repeated(size))
    }
    record(
      "/tmp/1400-outer-8193.jfr",
      () => {
        val _ = outerLeft(8193)()
      },
    )

  private def dense(size: Int): () => Int =
    val data = Dataset.fromColumns(Vector(Column.int32("id", counts(size))))
    () => rowsOf(data)

  private def nullable(size: Int): () => Int =
    val data = Dataset.fromColumns(
      Vector(Column.nullableInt32("id", counts(size), holes(size))),
    )
    () => rowsOf(data)

  private def text(size: Int): () => Int =
    val data = Dataset.fromColumns(
      Vector(
        Column.int32("id", counts(size)),
        Column.utf8("name", names(size)),
      ),
    )
    () => rowsOf(data)

  private def outerLeft(size: Int): () => Int =
    val (left, right) = sides(size, "v", "p")
    val joined = left.leftJoinColumns(right, 0, 0)
    () => rowsOf(joined)

  private def repeated(size: Int): () => Int =
    val (left, right) = sides(size, "v", "v")
    val joined = left.leftJoinColumns(right, 0, 0)
    () => rowsOf(joined)

  private def sides(
      size: Int,
      leftValue: String,
      rightValue: String,
  ): (Dataset[Row], Dataset[Row]) =
    val keys = counts(size)
    val rightKeys = everyThird(keys)
    val left = Dataset.fromColumns(
      Vector(Column.int32("k", keys), Column.int32(leftValue, keys)),
    )
    val right = Dataset.fromColumns(
      Vector(Column.int32("k", rightKeys), Column.int32(rightValue, scaled(rightKeys))),
    )
    (left, right)

  private def rowsOf(data: Dataset[Row]): Int =
    var count = 0
    data.collectColumns().foreach(batch => count += batch.rowCount)
    count

  private def report(label: String, size: Int, body: () => Int): Unit =
    var warm = 0
    while warm < Warmup do
      val _ = body()
      warm += 1
    val bean = ManagementFactory.getThreadMXBean
      .asInstanceOf[com.sun.management.ThreadMXBean]
    bean.setThreadAllocatedMemoryEnabled(true)
    val times = new Array[Long](Rounds)
    val bytes = new Array[Long](Rounds)
    var seen = 0
    var round = 0
    while round < Rounds do
      val before = allocated(bean)
      val start = System.nanoTime()
      seen = body()
      times(round) = System.nanoTime() - start
      bytes(round) = allocated(bean) - before
      round += 1
    val ms = median(times).toDouble / 1000000.0
    println(
      label + " rows=" + size + " out=" + seen + " medianMs=" + ms + " allocBytes=" + median(
        bytes,
      ),
    )

  private def allocated(bean: com.sun.management.ThreadMXBean): Long =
    var total = 0L
    val ids = bean.getAllThreadIds
    var index = 0
    while index < ids.length do
      val bytes = bean.getThreadAllocatedBytes(ids(index))
      if bytes > 0L then total += bytes
      index += 1
    total

  private def median(values: Array[Long]): Long =
    val copy = values.clone()
    java.util.Arrays.sort(copy)
    copy(copy.length / 2)

  private def record(path: String, body: () => Unit): Unit =
    val recording = new jdk.jfr.Recording()
    recording.enable("jdk.ObjectAllocationInNewTLAB")
    recording.enable("jdk.ExecutionSample")
    recording.setToDisk(true)
    recording.setDestination(Path.of(path))
    recording.start()
    try body()
    finally
      recording.stop()
      recording.close()
    println("jfr " + path)

  private def counts(size: Int): Array[Int] =
    val out = new Array[Int](size)
    var row = 0
    while row < size do
      out(row) = row
      row += 1
    out

  private def holes(size: Int): Array[Boolean] =
    val out = new Array[Boolean](size)
    var row = 0
    while row < size do
      out(row) = (row & 63) != 0
      row += 1
    out

  private def names(size: Int): Array[String] =
    val out = new Array[String](size)
    var row = 0
    while row < size do
      out(row) = "n" + row.toString
      row += 1
    out

  private def everyThird(keys: Array[Int]): Array[Int] =
    var count = 0
    var row = 0
    while row < keys.length do
      if keys(row) % 3 != 0 then count += 1
      row += 1
    val out = new Array[Int](count)
    var at = 0
    row = 0
    while row < keys.length do
      if keys(row) % 3 != 0 then
        out(at) = keys(row)
        at += 1
      row += 1
    out

  private def scaled(keys: Array[Int]): Array[Int] =
    val out = new Array[Int](keys.length)
    var row = 0
    while row < keys.length do
      out(row) = keys(row) * 10
      row += 1
    out
