package com.ewoodbury.scarlet.runtime.local

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger

import com.ewoodbury.scarlet.core.internal.JobScope

/**
 * Thread-safe storage keyed by an opaque Int id. Each entry records the active job, when there is
 * one, so [[releaseJob]] drops exactly that job's entries. A new store starts at id zero.
 */
private[scarlet] final class JobOwnedStore[Id, Value](wrap: Int => Id):
  private val storage = new ConcurrentHashMap[Id, Value]()
  private val owners = new ConcurrentHashMap[Id, java.lang.Long]()
  private val nextId = new AtomicInteger(0)
  private val writes = new AtomicInteger(0)

  def put(value: Value): Id =
    val id = wrap(nextId.getAndIncrement())
    storage.put(id, value)
    JobScope.current.foreach { job =>
      val _ = owners.put(id, java.lang.Long.valueOf(job))
    }
    val _ = writes.incrementAndGet()
    id

  def get(id: Id): Option[Value] =
    Option(storage.get(id))

  /** The entry for `id`, or an `IllegalArgumentException` naming `label` when it is absent. */
  def getOrThrow(id: Id, label: String): Value =
    Option(storage.get(id)).getOrElse(throw new IllegalArgumentException(s"$label not found"))

  def clear(): Unit =
    storage.clear()
    owners.clear()
    writes.set(0)

  def releaseJob(jobId: Long): Unit =
    val stale = new java.util.ArrayList[Id]()
    owners.forEach { (id, job) =>
      if job.longValue == jobId then { val _ = stale.add(id) }
    }
    stale.forEach { id =>
      val _ = storage.remove(id)
      val _ = owners.remove(id)
    }

  /** Entries currently stored. */
  def storedCount: Int = storage.size()

  /** Puts since construction or the last [[clear]]. Not decreased by [[releaseJob]]. */
  def writeCount: Int = writes.get()
