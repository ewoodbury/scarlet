package com.ewoodbury.scarlet.runtime.api

import com.ewoodbury.scarlet.core.internal.{Partition, PartitionId, ShuffleId}

private[scarlet] object ShuffleService:
  /**
   * Data layout for shuffle outputs keyed by `PartitionId`.
   */
  final case class ShuffleData[K, V](partitionedData: Map[PartitionId, Seq[(K, V)]])

/**
 * Service responsible for partitioning, storing, and retrieving shuffle data.
 */
private[scarlet] trait ShuffleService:
  import ShuffleService.ShuffleData

  /**
   * Partition key-value data across `numPartitions` using the provided partitioner.
   */
  def partitionByKey[K, V](
      data: Seq[Partition[(K, V)]],
      numPartitions: Int,
      partitioner: Partitioner,
  ): ShuffleData[K, V]

  /**
   * Persist a shuffle dataset and return its `ShuffleId`.
   */
  def write[K, V](shuffleData: ShuffleData[K, V]): ShuffleId

  /**
   * Persist already-partitioned values without consulting a [[Partitioner]]. The caller has
   * already assigned each value to a partition; this method does not re-hash keys. One record is
   * one batch (or other value), not one row. The default stores each value under a unit key so
   * [[write]] still job-tags the dataset.
   */
  def writePartitioned[V](partitionedData: Map[PartitionId, Seq[V]]): ShuffleId =
    write(
      ShuffleData(
        partitionedData.map { (id, values) =>
          id -> values.map(value => ((), value))
        },
      ),
    )

  /**
   * Values previously written by [[writePartitioned]] for one partition, in write order. The
   * partitioner is not consulted; one record is one batch (or other value), not one row.
   */
  def readValues[V](id: ShuffleId, partitionId: PartitionId): Seq[V] =
    readPartition[Unit, V](id, partitionId).data.iterator.map(_._2).toVector

  /**
   * Read one partition from a stored shuffle dataset.
   */
  def readPartition[K, V](id: ShuffleId, partitionId: PartitionId): Partition[(K, V)]

  /**
   * Number of partitions for a stored shuffle dataset.
   */
  def partitionCount(id: ShuffleId): Int

  /**
   * Clear all stored shuffle state (primarily for tests).
   */
  def clear(): Unit

  /**
   * Drops shuffle datasets written while [[com.ewoodbury.scarlet.core.internal.JobScope]] was
   * bound to `jobId`. The default is a no-op. Third-party services must override this to drop
   * their job-scoped data; otherwise the "nothing stored after N jobs" guarantee does not hold for
   * that implementation. `LocalShuffleService` overrides it.
   */
  def releaseJob(jobId: Long): Unit = ()
