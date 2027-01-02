package com.ewoodbury.scarlet.execution

import java.lang.management.{ManagementFactory, MemoryUsage}
import java.nio.file.{Files, Path}
import java.util.concurrent.atomic.AtomicLong

import scala.annotation.tailrec
import scala.jdk.CollectionConverters.*
import scala.util.Try
import scala.util.control.NonFatal

import javax.management.openmbean.CompositeData
import javax.management.{
  Notification,
  NotificationEmitter,
  NotificationFilter,
  NotificationListener,
}

/**
 * Bytes-per-input-row gate for CI.
 *
 * Measurement uses `ThreadMXBean.getTotalThreadAllocatedBytes` after two warm-up runs. A query
 * over its limit is measured once more, and then fails. Live memory after a collection is printed
 * and does not fail the job. A JVM without that method reports unavailable instead of inventing a
 * number. JDK 21 has the method, and JDK 17 has had it since 17.0.11.
 */
object AllocationBudget:

  val Unavailable: String = "allocation measurement unavailable"

  /** One measured run. `bytesPerRow` is allocated bytes divided by input rows. */
  final case class Sample(allocatedBytes: Long, inputRows: Long, liveBytes: Long):
    def bytesPerRow: Long = perRow(allocatedBytes, inputRows)

  /** The decision for one query. `passed` ignores `liveBytes`. */
  final case class Verdict(
      name: String,
      samples: Vector[Sample],
      limit: Long,
      passed: Boolean,
      detail: String,
  )

  final case class BudgetRow(name: String, bytesPerRow: Long, note: String)

  final case class BudgetFile(rows: Vector[BudgetRow], errors: Vector[String])

  /** Allocated bytes for each input row. An empty input keeps the whole allocation. */
  def perRow(allocatedBytes: Long, inputRows: Long): Long =
    if inputRows <= 0L then allocatedBytes else allocatedBytes / inputRows

  /** Ceiling of `value * 1.3`, the starting limit. */
  def timesRatio(value: Long): Long =
    if value > Long.MaxValue / 13L then Long.MaxValue else (value * 13L + 9L) / 10L

  /**
   * Passes when any measured run is within the limit. The caller measures a second time only after
   * the first run is over, so a passing verdict has one sample and a failing one has two.
   */
  def judge(limit: Long, samples: Vector[Sample]): Boolean =
    samples.exists(_.bytesPerRow <= limit)

  def format(name: String, sample: Sample, limit: Long, passed: Boolean): String =
    "ALLOC " + name +
      " bytesPerRow=" + sample.bytesPerRow.toString +
      " allocated=" + sample.allocatedBytes.toString +
      " inputRows=" + sample.inputRows.toString +
      " liveAfterGc=" + sample.liveBytes.toString +
      " limit=" + limit.toString +
      " passed=" + passed.toString

  /** `None` when this JVM has no `getTotalThreadAllocatedBytes`. Otherwise the process total. */
  def totalThreadAllocatedBytes(): Option[Long] =
    threadBean().flatMap { bean =>
      enable(bean)
      totalNow(bean)
    }

  /**
   * Two warm-ups, a collection, then one measured run. Live memory is the highest heap after a
   * collection during the run, or after a collection once the run returns.
   */
  def measure(warmups: Int, inputRows: Long)(body: => Unit): Option[Sample] =
    threadBean().flatMap { bean =>
      enable(bean)
      totalNow(bean).map { _ =>
        (0 until math.max(0, warmups)).foreach(_ => body)
        System.gc()
        waitMs(150L)
        val peak = new AtomicLong(0L)
        val (hear, emitters) = attach(peak)
        val before = totalNow(bean)
        try body
        finally
          waitMs(30L)
          detach(emitters, hear)
        val after = totalNow(bean)
        val allocated = (before, after) match
          case (Some(start), Some(end)) => math.max(0L, end - start)
          case _ => 0L
        Sample(allocated, inputRows, math.max(peak.get(), collectedLive()))
      }
    }

  /** Measures, retries once when the first run is over the limit, and prints live memory. */
  def check(name: String, limit: Long, warmups: Int, inputRows: Long)(body: => Unit): Verdict =
    measure(warmups, inputRows)(body) match
      case None =>
        Verdict(name, Vector.empty, limit, passed = false, Unavailable)
      case Some(first) =>
        val samples =
          if first.bytesPerRow <= limit then Vector(first)
          else
            measure(warmups, inputRows)(body) match
              case Some(second) => Vector(first, second)
              case None => Vector(first)
        val passed = judge(limit, samples)
        val detail = if passed then "pass" else "over budget"
        samples.foreach(sample => println(format(name, sample, limit, passed)))
        Verdict(name, samples, limit, passed, detail)

  def parse(text: String): BudgetFile =
    val empty = (Vector.empty[BudgetRow], Vector.empty[String])
    val (rows, errors) =
      text.linesIterator.zipWithIndex.foldLeft(empty) { case ((soFar, problems), (line, number)) =>
        parseLine(line) match
          case Parsed.Skip =>
            (soFar, problems)
          case Parsed.Bad(message) =>
            (soFar, problems :+ ("line " + (number + 1).toString + ": " + message))
          case Parsed.Got(row) =>
            if soFar.exists(_.name == row.name) then
              (soFar, problems :+ ("line " + (number + 1).toString + ": duplicate " + row.name))
            else (soFar :+ row, problems)
      }
    BudgetFile(rows, errors)

  def resourceText(): String =
    Option(getClass.getResourceAsStream("/allocation-budget.txt")).fold("") { stream =>
      val source = scala.io.Source.fromInputStream(stream, "UTF-8")
      try source.mkString
      finally source.close()
    }

  /**
   * The class with the most allocated bytes in one flight recording of `body`.
   *
   * One recording is discarded so class loading is not the sample. The kept recording counts
   * `jdk.ObjectAllocationSample` weights. A new TLAB's size is not the object's size, so those
   * events are ignored. Large objects allocated outside a TLAB are the fallback when a short run
   * produced no samples.
   */
  def hottestAllocatedClass(body: => Unit): Option[String] =
    val _ = recordHottest(body)
    recordHottest(body)

  private def recordHottest(body: => Unit): Option[String] =
    val recording = new jdk.jfr.Recording()
    try
      recording.setMaxSize(32L * 1024L * 1024L)
      recording.setDumpOnExit(false)
      val sample = recording.enable("jdk.ObjectAllocationSample")
      val _ = sample.`with`("throttle", "1000/s")
      val _ = recording.enable("jdk.ObjectAllocationOutsideTLAB")
      recording.start()
      body
      recording.stop()
      val path = Files.createTempFile("scarlet-alloc-", ".jfr")
      try
        recording.dump(path)
        hottestIn(path)
      finally
        val _ = Files.deleteIfExists(path)
    catch case NonFatal(_) => None
    finally recording.close()

  private enum Parsed:
    case Skip
    case Bad(message: String)
    case Got(row: BudgetRow)

  private def parseLine(line: String): Parsed =
    val trimmed = line.trim
    if trimmed.isEmpty || trimmed.startsWith("#") then Parsed.Skip
    else
      val hash = trimmed.indexOf('#')
      val body = if hash < 0 then trimmed else trimmed.substring(0, hash).trim
      val note = if hash < 0 then "" else trimmed.substring(hash + 1).trim
      val parts = body.split("\\s+").toVector.filter(_.nonEmpty)
      (parts.lift(0), parts.lift(1).flatMap(_.toLongOption)) match
        case (Some(name), Some(limit)) if limit >= 0L =>
          Parsed.Got(BudgetRow(name, limit, note))
        case (Some(name), _) =>
          Parsed.Bad(name + " needs a non-negative byte limit")
        case _ =>
          Parsed.Bad("expected: name limit")

  private def threadBean(): Option[com.sun.management.ThreadMXBean] =
    ManagementFactory
      .getPlatformMXBeans(classOf[com.sun.management.ThreadMXBean])
      .asScala
      .headOption

  private def enable(bean: com.sun.management.ThreadMXBean): Unit =
    if bean.isThreadAllocatedMemorySupported && !bean.isThreadAllocatedMemoryEnabled then
      bean.setThreadAllocatedMemoryEnabled(true)

  private def totalNow(bean: com.sun.management.ThreadMXBean): Option[Long] =
    // HotSpotThreadImpl lives in an unexported package, so reflecting on the runtime class and
    // then invoking throws IllegalAccessException. The public interface method is callable.
    Try(
      classOf[com.sun.management.ThreadMXBean].getMethod("getTotalThreadAllocatedBytes"),
    ).toOption.flatMap { method =>
      Try(method.invoke(bean)).toOption
        .collect { case value: java.lang.Long =>
          value.longValue
        }
        .filter(_ >= 0L)
    }

  private def attach(
      peak: AtomicLong,
  ): (NotificationListener, Vector[NotificationEmitter]) =
    val hear = hearGc(peak)
    val emitters = ManagementFactory.getGarbageCollectorMXBeans.asScala.toVector.collect {
      case emitter: NotificationEmitter => emitter
    }
    val filter = new NotificationFilter:
      def isNotificationEnabled(notification: Notification): Boolean =
        notification.getType ==
          com.sun.management.GarbageCollectionNotificationInfo.GARBAGE_COLLECTION_NOTIFICATION
    emitters.foreach(emitter => emitter.addNotificationListener(hear, filter, ""))
    (hear, emitters)

  private def detach(emitters: Vector[NotificationEmitter], hear: NotificationListener): Unit =
    emitters.foreach { emitter =>
      try emitter.removeNotificationListener(hear)
      catch case _: javax.management.ListenerNotFoundException => ()
    }

  private def hearGc(peak: AtomicLong): NotificationListener =
    new NotificationListener:
      def handleNotification(notification: Notification, handback: Any): Unit =
        try
          if notification.getType ==
              com.sun.management.GarbageCollectionNotificationInfo.GARBAGE_COLLECTION_NOTIFICATION
          then
            notification.getUserData match
              case data: CompositeData =>
                val info = com.sun.management.GarbageCollectionNotificationInfo.from(data)
                val live = liveOf(info.getGcInfo.getMemoryUsageAfterGc)
                val _ = peak.accumulateAndGet(live, (left, right) => math.max(left, right))
              case _ => ()
        catch case NonFatal(_) => ()

  private def liveOf(usage: java.util.Map[String, MemoryUsage]): Long =
    usage.asScala.foldLeft(0L) { (sum, entry) =>
      val key = entry._1
      if key.contains("Code") || key.contains("Meta") || key.contains("Class") then sum
      else sum + math.max(0L, entry._2.getUsed)
    }

  private def collectedLive(): Long =
    val _ = System.gc()
    ManagementFactory.getMemoryPoolMXBeans.asScala.foldLeft(0L) { (sum, pool) =>
      val name = pool.getName
      val skipped = name.contains("Code") || name.contains("Meta") || name.contains("Class")
      if skipped then sum
      else Option(pool.getCollectionUsage).fold(sum)(usage => sum + math.max(0L, usage.getUsed))
    }

  private def hottestIn(path: Path): Option[String] =
    val file = new jdk.jfr.consumer.RecordingFile(path)
    try
      val (sample, outside) = readTotals(file)
      val chosen = if sample.nonEmpty then sample else outside
      val ranked = chosen.toList.sortBy { case (_, bytes) => bytes }
      ranked.lastOption.map { case (name, _) => name }
    finally file.close()

  private def readTotals(
      file: jdk.jfr.consumer.RecordingFile,
  ): (Map[String, Long], Map[String, Long]) =
    @tailrec
    def loop(
        acc: (Map[String, Long], Map[String, Long]),
    ): (Map[String, Long], Map[String, Long]) =
      if !file.hasMoreEvents then acc
      else loop(addEvent(acc, file.readEvent()))
    loop((Map.empty[String, Long], Map.empty[String, Long]))

  private def addEvent(
      acc: (Map[String, Long], Map[String, Long]),
      event: jdk.jfr.consumer.RecordedEvent,
  ): (Map[String, Long], Map[String, Long]) =
    val kind = event.getEventType.getName
    if kind != "jdk.ObjectAllocationSample" && kind != "jdk.ObjectAllocationOutsideTLAB" then acc
    else
      val name = className(event)
      val bytes = eventBytes(event, kind)
      val (sample, outside) = acc
      if kind == "jdk.ObjectAllocationSample" then
        (sample.updated(name, sample.getOrElse(name, 0L) + bytes), outside)
      else (sample, outside.updated(name, outside.getOrElse(name, 0L) + bytes))

  private def className(event: jdk.jfr.consumer.RecordedEvent): String =
    Try(event.getClass("objectClass")).toOption
      .flatMap(recorded => Option(recorded.getName))
      .filter(_.nonEmpty)
      .getOrElse("unknown")

  private def waitMs(millis: Long): Unit =
    java.util.concurrent.locks.LockSupport.parkNanos(millis * 1000000L)

  private def eventBytes(event: jdk.jfr.consumer.RecordedEvent, kind: String): Long =
    val field = if kind == "jdk.ObjectAllocationSample" then "weight" else "allocationSize"
    Try(event.getLong(field)).toOption.filter(_ > 0L).getOrElse(1L)
