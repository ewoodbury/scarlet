package com.ewoodbury.scarlet.runtime.local

import scala.collection.mutable

import com.ewoodbury.scarlet.core.internal.{Partition, PartitionId, ShuffleId}
import com.ewoodbury.scarlet.core.{MemoryLimitExceededException, QueryOptions}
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
    "org.wartremover.warts.Var",
  ),
)
private[scarlet] final class LocalShuffleService extends ShuffleService:
  import ShuffleService.ShuffleData

  // Global storage shared across all threads to ensure writers/readers see the same data
  private val store = new JobOwnedStore[ShuffleId, ShuffleData[?, ?]](ShuffleId(_))

  /** Partitions keyed data; a null key is routed by the partitioner rather than rejected here. */
  def partitionByKey[K, V](
      data: Seq[Partition[(K, V)]],
      numPartitions: Int,
      partitioner: Partitioner,
  ): ShuffleData[K, V] =
    val partitionedData = mutable.Map[PartitionId, mutable.Buffer[(K, V)]]()
    for i <- 0 until math.max(numPartitions, 0) do
      partitionedData(PartitionId(i)) = mutable.Buffer.empty[(K, V)]

    var rows = 0L
    for
      partition <- data
      (key, value) <- partition.data
    do
      val pid = PartitionId(partitioner.partition(key, numPartitions))
      partitionedData(pid) += ((key, value))
      rows += 1L

    QueryOptions.current.memoryLimitBytes.foreach { limit =>
      val estimate = rows * 64L
      if estimate > limit then throw MemoryLimitExceededException(limit, estimate)
    }

    ShuffleData(partitionedData.map { case (id, buf) => (id, buf.toSeq) }.toMap)

  def write[K, V](shuffleData: ShuffleData[K, V]): ShuffleId =
    store.put(shuffleData)

  def readPartition[K, V](id: ShuffleId, partitionId: PartitionId): Partition[(K, V)] =
    val typed = store.getOrThrow(id, s"Shuffle ID ${id.toInt}").asInstanceOf[ShuffleData[K, V]]
    Partition(typed.partitionedData.getOrElse(partitionId, Seq.empty[(K, V)]))

  def partitionCount(id: ShuffleId): Int =
    store.getOrThrow(id, s"Shuffle ID ${id.toInt}").partitionedData.size

  def clear(): Unit = store.clear()

  override def releaseJob(jobId: Long): Unit = store.releaseJob(jobId)

  /** Shuffle datasets currently stored. A count of a width change leaves this at zero. */
  def storedCount: Int = store.storedCount

  /** Shuffle writes since construction or the last [[clear]]. Not decreased by release. */
  def writeCount: Int = store.writeCount
