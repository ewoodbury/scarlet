package com.ewoodbury.scarlet.execution

import java.lang.management.ManagementFactory
import java.nio.file.{Files, Paths}
import com.ewoodbury.scarlet.core.internal.*

/** Audit-only operator timing. Not for merging. */
@SuppressWarnings(Array("org.wartremover.warts.All"))
object OpTrace:
  /** The JFR commit flips this. */
  val Jfr: Boolean = false
  val Rounds: Int = 40
  @volatile var on: Boolean = false
  private val lines = new java.lang.StringBuilder
  private var depth = 0
  private var t0 = 0L
  private var w0 = 0L
  private var c0 = 0L
  private var g0 = 0L
  private var j0 = 0L
  private val os = ManagementFactory.getOperatingSystemMXBean.asInstanceOf[com.sun.management.OperatingSystemMXBean]
  private val gcs = ManagementFactory.getGarbageCollectorMXBeans
  private val jit = ManagementFactory.getCompilationMXBean
  private def gc: Long = { var s = 0L; gcs.forEach(b => s += b.getCollectionTime); s }
  private var owner: Thread = null
  def start(): Unit = { lines.setLength(0); depth = 0; owner = Thread.currentThread; c0 = os.getProcessCpuTime; g0 = gc; j0 = jit.getTotalCompilationTime; w0 = System.currentTimeMillis; t0 = System.nanoTime; on = true }
  def stop(q: String): Unit =
    on = false
    val ms = (System.nanoTime - t0) / 1e6
    System.err.println(f"ROUND\t$q\t$w0\t${System.currentTimeMillis}\t$ms%.2f\t${(os.getProcessCpuTime - c0) / 1e6}%.0f\t${gc - g0}\t${jit.getTotalCompilationTime - j0}")
    System.err.print(lines)
  /** CPU ticks (10 ms) and page faults by thread name, digits removed. */
  def threads(): Map[String, (Long, Long)] =
    val m = scala.collection.mutable.Map.empty[String, (Long, Long)]
    val dir = Paths.get("/proc/self/task").toFile.listFiles
    if dir != null then dir.foreach { d =>
      try
        val s = Files.readString(d.toPath.resolve("stat"))
        val a = s.indexOf('('); val b = s.lastIndexOf(')')
        val name = s.substring(a + 1, b).replaceAll("[0-9]+", "")
        val f = s.substring(b + 2).split(' ')
        val old = m.getOrElse(name, (0L, 0L))
        m(name) = (old._1 + f(11).toLong + f(12).toLong, old._2 + f(7).toLong)
      catch case _: Throwable => ()
    }
    m.toMap
  def threadDelta(q: String, before: Map[String, (Long, Long)]): Unit =
    val now = threads()
    val text = now.toVector.map { (k, v) => val o = before.getOrElse(k, (0L, 0L)); (k, (v._1 - o._1) * 10, v._2 - o._2) }
      .filter(x => x._2 > 0 || x._3 > 100).sortBy(-_._2).map(x => s"${x._1}=${x._2}/${x._3}").mkString("\t")
    System.err.println(s"THREADS\t$q\t$Rounds\t$text")
  def apply(label: => String)(body: => Seq[Partition[WideColumnExchange.ColumnSlice]]): Seq[Partition[WideColumnExchange.ColumnSlice]] =
    if !on || (Thread.currentThread ne owner) then body
    else
      depth += 1
      val d = depth
      val s = System.nanoTime; val c = os.getProcessCpuTime; val g = gc
      val out = try body finally depth -= 1
      val e = System.nanoTime
      var rows = 0L; var n = 0; var cols = 0
      if out.isInstanceOf[Vector[?]] || out.isInstanceOf[List[?]] then
        out.foreach(_.data.foreach { x => rows += x.batch.length; n += 1; cols = x.batch.columns.length })
      val text = label.replace('\n', ' ').replace('\t', ' ')
      lines.append(f"OP\t$d\t${(s - t0) / 1e6}%.1f\t${(e - s) / 1e6}%.1f\t${(os.getProcessCpuTime - c) / 1e6}%.0f\t${gc - g}\t$rows\t$n\t$cols\t${text.take(400)}\n")
      out
