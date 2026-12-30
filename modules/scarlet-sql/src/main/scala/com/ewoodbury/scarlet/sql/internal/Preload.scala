package com.ewoodbury.scarlet.sql.internal

import java.io.{BufferedReader, IOException, InputStreamReader}
import java.nio.charset.StandardCharsets
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}

import scala.jdk.CollectionConverters.*

/**
 * Loads the classes of a first query on spare CPUs while the caller parses and binds it.
 *
 * Most of a first query is the JVM reading and verifying some 1,500 classes one after another, and
 * the JVM can do that on several threads. `first-query.txt` names the classes in the order a query
 * needs them. A wrong or missing name costs time and never changes a result. `Latency` in
 * `scarlet-bench` writes the file, and `docs/STARTUP.md` has the command.
 *
 * No class is initialized here: no code of a listed class runs, so the threads cannot deadlock
 * with the caller over two static initializers. The threads are daemons and end after the list.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.Null"))
private[sql] object Preload:

  /** The system property that turns this off when it is `false`. */
  private[sql] val Property = "scarlet.preload"

  private[sql] val Names = "first-query.txt"

  /** Two threads get nearly all of the gain, because classes wait for their superclasses. */
  private val Threads = 2

  private val started = new AtomicBoolean

  /** Starts the threads on the first call. With one CPU they would only delay the caller. */
  def start(): Unit =
    if started.compareAndSet(false, true) then
      val off = "false".equalsIgnoreCase(System.getProperty(Property))
      val spare = if off then 0 else Runtime.getRuntime.availableProcessors - 1
      if spare > 0 then
        val run = new Load
        var at = 0
        while at < math.min(spare, Threads) do
          // No inherited thread locals: they could hold a caller's data.
          val thread = new Thread(null, run, s"scarlet-preload-$at", 0L, false)
          thread.setDaemon(true)
          thread.start()
          at += 1

  private[sql] def names(): Array[String] =
    val stream = classOf[Load].getResourceAsStream(Names)
    if stream == null then Array.empty[String]
    else
      val reader = new BufferedReader(new InputStreamReader(stream, StandardCharsets.UTF_8))
      try reader.lines().iterator().asScala.toArray
      finally reader.close()

  private final class Load extends Runnable:

    private val next = new AtomicInteger

    private lazy val all: Array[String] = names()

    def run(): Unit =
      try
        val loader = classOf[Load].getClassLoader
        var at = next.getAndIncrement()
        while at < all.length do
          link(all(at), loader)
          at = next.getAndIncrement()
      catch case _: IOException | _: RuntimeException => ()

    private def link(name: String, loader: ClassLoader): Unit =
      try
        /* Reading the constructors makes the JVM verify and link the class, which loading does
         * not. */
        val _ = Class.forName(name, false, loader).getDeclaredConstructors
      catch case _: ClassNotFoundException | _: LinkageError => ()
