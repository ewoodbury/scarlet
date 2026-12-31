package com.ewoodbury.scarlet.execution

import java.lang.management.ManagementFactory
import java.nio.file.Path

import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.Row

/**
 * Local allocation check for lazy dictionary text on the columnar result path. Not a cluster
 * result and not a CI test.
 *
 * Run with
 * `sbt "scarlet-tests/Test/runMain com.ewoodbury.scarlet.execution.ColumnarResultBench1401"`.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Var",
    "org.wartremover.warts.Null",
    "org.wartremover.warts.AsInstanceOf",
  ),
)
object ColumnarResultBench1401:

  private val Sizes = Array(0, 63, 64, 65, 8192, 8193)
  private val Warmup = 2
  private val Rounds = 5

  def main(args: Array[String]): Unit =
    val _ = args
    println(System.getProperty("java.vm.name") + " " + System.getProperty("java.vm.version"))
    println(
      System.getProperty("os.name") + " " + System.getProperty("os.arch") +
        " processors " + Runtime.getRuntime.availableProcessors(),
    )
    Sizes.foreach { size =>
      val low = math.min(4, math.max(size, 1))
      report("low-none", size, () => none(words(size, low)))
      report("low-ints", size, () => intsOnly(words(size, low), 1))
      report("low-text", size, () => textToo(words(size, low), 0))
      report("high-none", size, () => none(words(size, math.max(size, 1))))
      report("high-ints", size, () => intsOnly(words(size, math.max(size, 1)), 1))
      report("high-text", size, () => textToo(words(size, math.max(size, 1)), 0))
      report("nullable-ints", size, () => intsOnly(nullable(size, low), 1))
      report("nullable-text", size, () => textToo(nullable(size, low), 0))
      report("outer-ints", size, () => intsOnly(outer(size), 0))
      report("outer-text", size, () => textToo(outer(size), 1))
    }
    record(
      "/tmp/1401-low-ints-8192.jfr",
      () => {
        val _ = intsOnly(words(8192, 4), 1)
      },
    )

  private def words(rows: Int, distinct: Int): Dataset[Row] =
    val text = Array.tabulate(rows)(row => "w" + (row % distinct).toString)
    val ids = Array.tabulate(rows)(identity)
    Dataset.fromColumns(Vector(Column.utf8("s", text), Column.int32("id", ids)))

  private def nullable(rows: Int, distinct: Int): Dataset[Row] =
    val text = Array.tabulate(rows)(row => "w" + (row % distinct).toString)
    val ids = Array.tabulate(rows)(identity)
    val present = Array.tabulate(rows)(row => row != 0 && row != 63 && row != 64 && row != 65)
    Dataset.fromColumns(
      Vector(
        Column.nullableUtf8("s", text, present),
        Column.nullableInt32("id", ids, present),
      ),
    )

  private def outer(rows: Int): Dataset[Row] =
    val keys = Array.tabulate(rows)(identity)
    val text = Array.tabulate(rows)(row => "w" + (row % 4).toString)
    val left = Dataset.fromColumns(Vector(Column.int32("k", keys), Column.utf8("s", text)))
    val rightKeys = Array.tabulate(rows)(row => row * 2)
    val right = Dataset.fromColumns(Vector(Column.int32("k", rightKeys)))
    left.leftJoinColumns(right, 0, 0)

  private def none(data: Dataset[Row]): Int =
    var sum = 0
    data.collectColumns().foreach(batch => sum += batch.rowCount)
    sum

  private def intsOnly(data: Dataset[Row], ordinal: Int): Int =
    var sum = 0
    data.collectColumns().foreach { batch =>
      val ids = batch.ints(ordinal)
      var row = 0
      while row < batch.rowCount do
        sum += ids(row)
        row += 1
      sum += batch.columnCount
    }
    sum

  private def textToo(data: Dataset[Row], ordinal: Int): Int =
    var sum = 0
    data.collectColumns().foreach { batch =>
      val text = batch.strings(ordinal)
      var row = 0
      while row < text.length do
        sum += text(row).length
        row += 1
    }
    sum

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
      label + " rows=" + size + " out=" + seen + " medianMs=" + ms +
        " allocBytes=" + median(bytes),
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
