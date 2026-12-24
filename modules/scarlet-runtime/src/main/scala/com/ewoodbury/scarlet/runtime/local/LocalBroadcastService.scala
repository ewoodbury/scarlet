package com.ewoodbury.scarlet.runtime.local

import com.ewoodbury.scarlet.core.internal.BroadcastId
import com.ewoodbury.scarlet.runtime.api.BroadcastService

/**
 * Named erasure boundary: the storage is keyed by id, not by element type, so retrieval casts back
 * to the caller's T. Safe because a BroadcastId is only ever handed out together with data of the
 * matching element type.
 */
@SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
private[scarlet] final class LocalBroadcastService extends BroadcastService:
  // Thread-safe storage for broadcast variables
  private val store = new JobOwnedStore[BroadcastId, Seq[?]](BroadcastId(_))

  def broadcast[T](data: Seq[T]): BroadcastId =
    store.put(data)

  def getBroadcast[T](id: BroadcastId): Seq[T] =
    store.get(id) match
      case Some(data) => data.asInstanceOf[Seq[T]]
      case None => throw new IllegalArgumentException(s"Broadcast ID ${id.toInt} not found")

  def clear(): Unit = store.clear()

  override def releaseJob(jobId: Long): Unit = store.releaseJob(jobId)

  /** Broadcast datasets currently stored. */
  def storedCount: Int = store.storedCount

  /** Broadcasts since construction or the last [[clear]]. Not decreased by release. */
  def writeCount: Int = store.writeCount
