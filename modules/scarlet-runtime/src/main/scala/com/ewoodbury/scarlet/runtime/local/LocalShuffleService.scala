package com.ewoodbury.scarlet.runtime.local

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger

import scala.collection.mutable

import com.ewoodbury.scarlet.core.{JobScope, Partition, PartitionId, ShuffleId}
import com.ewoodbury.scarlet.runtime.api.{Partitioner, ShuffleService}

/**
 * Named erasure boundary: shuffle storage is keyed by id, not by record type, so reads cast back
 * to the reader's (K, V). Safe because a ShuffleId is only ever returned together with data of the
 * matching record type.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.MutableDataStructures",
    "org.wartremover.warts.AsInstanceOf",
    "org.wartremover.warts.Equals",
  ),
)
private[scarlet] final class LocalShuffleService extends ShuffleService:
  import ShuffleService.ShuffleData

  // Global storage shared across all threads to ensure writers/readers see the same data
  private val storage = new ConcurrentHashMap[ShuffleId, ShuffleData[?, ?]]()
  private val owners = new ConcurrentHashMap[ShuffleId, java.lang.Long]()
  private val nextShuffleId = new AtomicInteger(0)
  private val writes = new AtomicInteger(0)

  /** Partitions keyed data; a null key is routed by the partitioner rather than rejected here. */
  def partitionByKey[K, V](
      data: Seq[Partition[(K, V)]],
      numPartitions: Int,
      partitioner: Partitioner,
  ): ShuffleData[K, V] =
    val partitionedData = mutable.Map[PartitionId, mutable.Buffer[(K, V)]]()
    for i <- 0 until math.max(numPartitions, 0) do
      partitionedData(PartitionId(i)) = mutable.Buffer.empty[(K, V)]

    for
      partition <- data
      (key, value) <- partition.data
    do
      val pid = PartitionId(partitioner.partition(key, numPartitions))
      partitionedData(pid) += ((key, value))

    ShuffleData(partitionedData.map { case (id, buf) => (id, buf.toSeq) }.toMap)

  def write[K, V](shuffleData: ShuffleData[K, V]): ShuffleId =
    val id = ShuffleId(nextShuffleId.getAndIncrement())
    storage.put(id, shuffleData)
    JobScope.current.foreach { job =>
      val _ = owners.put(id, java.lang.Long.valueOf(job))
    }
    val _ = writes.incrementAndGet()
    id

  def readPartition[K, V](id: ShuffleId, partitionId: PartitionId): Partition[(K, V)] =
    Option(storage.get(id)) match
      case Some(sd) =>
        val typed = sd.asInstanceOf[ShuffleData[K, V]]
        val partData = typed.partitionedData.getOrElse(partitionId, Seq.empty[(K, V)])
        Partition(partData)
      case None => throw new IllegalArgumentException(s"Shuffle ID ${id.toInt} not found")

  def partitionCount(id: ShuffleId): Int =
    Option(storage.get(id)) match
      case Some(sd) => sd.partitionedData.size
      case None => throw new IllegalArgumentException(s"Shuffle ID ${id.toInt} not found")

  def clear(): Unit =
    storage.clear()
    owners.clear()
    writes.set(0)

  override def releaseJob(jobId: Long): Unit =
    val stale = new java.util.ArrayList[ShuffleId]()
    owners.forEach { (id, job) =>
      if job.longValue == jobId then { val _ = stale.add(id) }
    }
    stale.forEach { id =>
      val _ = storage.remove(id)
      val _ = owners.remove(id)
    }

  /** Shuffle datasets currently stored. A count of a width change leaves this at zero. */
  def storedCount: Int = storage.size()

  /** Shuffle writes since construction or the last [[clear]]. Not decreased by release. */
  def writeCount: Int = writes.get()
