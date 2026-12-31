package com.ewoodbury.scarlet.execution

import java.lang.management.ManagementFactory

import com.ewoodbury.scarlet.columnar.internal.WideBatch
import com.ewoodbury.scarlet.core.BinaryBytes
import com.ewoodbury.scarlet.core.internal.*

/**
 * Local microbenchmark for assignment 1363: ResultRows.of, WideBatch.decode and WideColumns.rows.
 */
@SuppressWarnings(
  Array("org.wartremover.warts.AsInstanceOf", "org.wartremover.warts.Any"),
)
object DecodeBench1363:

  private def table(rows: Int): WideColumns =
    val present = Array.tabulate(rows)(i => i % 7 != 0)
    val strings = Array.tabulate(rows)(i => s"value-${i % 31}")
    WideColumns(
      Vector(
        WideInput.ints("i", Array.tabulate(rows)(identity)),
        WideInput.nullableInts("ni", Array.tabulate(rows)(i => i * 3), present),
        WideInput.longs("l", Array.tabulate(rows)(i => i.toLong * 5L)),
        WideInput.nullableLongs("nl", Array.tabulate(rows)(i => i.toLong), present),
        WideInput.doubles("d", Array.tabulate(rows)(i => i / 3.0)),
        WideInput.nullableDoubles("nd", Array.tabulate(rows)(i => i / 5.0), present),
        WideInput.nullableFloats("nf", Array.tabulate(rows)(i => i.toFloat), present),
        WideInput.nullableBools("nb", Array.tabulate(rows)(i => i % 2 == 0), present),
        WideInput.strings("s", strings),
        WideInput.nullableStrings("ns", strings, present),
        WideInput.decimals("dec", 18, 2, Array.tabulate(rows)(i => i.toLong * 100L)),
        WideInput.dates("day", Array.tabulate(rows)(i => i % 900)),
        WideInput.timestamps("ts", Array.tabulate(rows)(i => i.toLong * 1000L)),
        WideInput.times("tm", Array.tabulate(rows)(i => (i % 86400).toLong * 1000L)),
        WideInput.nullableBinaries(
          "bin",
          Array.tabulate(rows)(i => BinaryBytes.ofStored(Array(i.toByte))),
          present,
        ),
        WideInput
          .uuids("u", Array.tabulate(rows)(i => i.toLong), Array.tabulate(rows)(i => -i.toLong)),
        WideInput.nullableInts("allnull", new Array[Int](rows), new Array[Boolean](rows)),
        WideInput.ints("dense", Array.tabulate(rows)(i => i * 2)),
      ),
    )

  private def allocated: Long =
    val bean = ManagementFactory.getThreadMXBean.asInstanceOf[com.sun.management.ThreadMXBean]
    bean.getCurrentThreadAllocatedBytes

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def measure(rounds: Int)(body: () => Unit): (Double, Long) =
    var warm = 0
    while warm < 3 do
      body()
      warm += 1
    val times = new Array[Long](rounds)
    var bytes = 0L
    var at = 0
    while at < rounds do
      val before = allocated
      val started = System.nanoTime()
      body()
      val took = System.nanoTime() - started
      times(at) = took
      bytes += allocated - before
      at += 1
    java.util.Arrays.sort(times)
    (times(rounds / 2) / 1e6, bytes / rounds)

  def main(args: Array[String]): Unit =
    val rowsList = Vector(0, 63, 64, 65, 8192, 8193)
    rowsList.foreach { rows =>
      val wide = table(rows)
      val fields = wide.fields
      val batch = WideBatch.encode(wide)
      val account = new MemoryAccount(() => 1L << 30, () => false, () => None)
      val (decodeMs, decodeBytes) =
        measure(7)(() => {
          val _ = WideBatch.decode(batch, fields)
        })
      val (resultMs, resultBytes) =
        measure(7)(() => {
          val _ = ResultRows.scoped(account)(_.of(fields, batch))
        })
      val (wideMs, wideBytes) =
        measure(7)(() => {
          val _ = ResultRows.scoped(account)(_.of(wide))
        })
      println(
        f"rows=$rows%5d decode=${decodeMs}%.3fms/${decodeBytes}B " +
          f"resultRows=${resultMs}%.3fms/${resultBytes}B wideRows=${wideMs}%.3fms/${wideBytes}B",
      )
    }
