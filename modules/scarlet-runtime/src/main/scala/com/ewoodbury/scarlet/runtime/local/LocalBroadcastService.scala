package com.ewoodbury.scarlet.runtime.local

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger

import com.ewoodbury.scarlet.core.{BroadcastId, JobScope}
import com.ewoodbury.scarlet.runtime.api.BroadcastService

/**
 * Named erasure boundary: the storage is keyed by id, not by element type, so retrieval casts back
 * to the caller's T. Safe because a BroadcastId is only ever handed out together with data of the
 * matching element type.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.MutableDataStructures",
    "org.wartremover.warts.AsInstanceOf",
    "org.wartremover.warts.Equals",
  ),
)
private[scarlet] final class LocalBroadcastService extends BroadcastService:
  // Thread-safe storage for broadcast variables
  private val storage = new ConcurrentHashMap[BroadcastId, Seq[?]]()
  private val owners = new ConcurrentHashMap[BroadcastId, java.lang.Long]()
  private val nextBroadcastId = new AtomicInteger(0)
  private val writes = new AtomicInteger(0)

  def broadcast[T](data: Seq[T]): BroadcastId =
    val id = BroadcastId(nextBroadcastId.getAndIncrement())
    storage.put(id, data)
    JobScope.current.foreach { job =>
      val _ = owners.put(id, java.lang.Long.valueOf(job))
    }
    val _ = writes.incrementAndGet()
    id

  def getBroadcast[T](id: BroadcastId): Seq[T] =
    Option(storage.get(id)) match
      case Some(data) => data.asInstanceOf[Seq[T]]
      case None => throw new IllegalArgumentException(s"Broadcast ID ${id.toInt} not found")

  def clear(): Unit =
    storage.clear()
    owners.clear()
    writes.set(0)

  override def releaseJob(jobId: Long): Unit =
    val stale = new java.util.ArrayList[BroadcastId]()
    owners.forEach { (id, job) =>
      if job.longValue == jobId then { val _ = stale.add(id) }
    }
    stale.forEach { id =>
      val _ = storage.remove(id)
      val _ = owners.remove(id)
    }

  /** Broadcast datasets currently stored. */
  def storedCount: Int = storage.size()

  /** Broadcasts since construction or the last [[clear]]. Not decreased by release. */
  def writeCount: Int = writes.get()
