package com.ewoodbury.scarlet.columnar.internal

import java.util.concurrent.atomic.AtomicReference

import scala.annotation.unused

import com.ewoodbury.scarlet.core.internal.JobScope

/**
 * One listener for a published spill file. [[note]] returns before it reads the kind or the job id
 * when the listener is disabled, so a process with JFR off does not allocate on this path.
 *
 * [[using]] names the files published on this thread. Other publishes are [[Columnar]]. The query
 * id is the job bound on the publishing thread.
 */
@SuppressWarnings(Array("org.wartremover.warts.Null", "org.wartremover.warts.Equals"))
private[scarlet] object SpillPublish:

  val Columnar: String = "columnar"

  trait Hook:
    def enabled: Boolean
    def note(queryId: String, kind: String, bytes: Long): Unit

  private object Off extends Hook:
    def enabled: Boolean = false
    def note(@unused queryId: String, @unused kind: String, @unused bytes: Long): Unit = ()

  private val hook = new AtomicReference[Hook](Off)
  private val kinds = new ThreadLocal[String]()

  def install(next: Hook): Unit =
    hook.set(next)

  def using[A](kind: String)(body: => A): A =
    val previous = kinds.get()
    kinds.set(kind)
    try body
    finally if previous == null then kinds.remove() else kinds.set(previous)

  def note(bytes: Long): Unit =
    val current = hook.get()
    if current.enabled then
      val named = kinds.get()
      val kind = if named == null then Columnar else named
      val queryId = JobScope.current.fold("")(id => java.lang.Long.toString(id))
      current.note(queryId, kind, bytes)
