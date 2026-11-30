package com.ewoodbury.scarlet.execution

import com.typesafe.scalalogging.StrictLogging

import com.ewoodbury.scarlet.core.{Partition, PartitionId, Plan, ShuffleId}
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.runtime.api.{RunnableTask, ShuffleService, TaskScheduler}

/**
 * Executor for handling different join strategies.
 *
 * Named erasure boundary: join tasks operate on co-partitioned shuffle reads whose record types
 * are erased in stage transport; task results are cast back to the partition sequence the stage
 * graph expects. Safe because every task in a submission produces the same record type as the
 * stage it belongs to.
 */
final class JoinExecutor(query: QueryContext) extends StrictLogging:

  def this(shuffle: ShuffleService, scheduler: TaskScheduler) =
    this(QueryContext.fromComponents(shuffle, scheduler, ScarletRuntime.get.partitioner))

  private val shuffle = query.shuffle
  private val scheduler = query.scheduler

  /**
   * Select the best join strategy based on data size heuristics.
   */
  def selectJoinStrategy(
      leftShuffleId: ShuffleId,
      rightShuffleId: ShuffleId,
  ): Plan.JoinStrategy = {
    val leftSize = estimateShuffleSize(leftShuffleId)
    val rightSize = estimateShuffleSize(rightShuffleId)
    val broadcastThreshold = query.conf.broadcastJoinThreshold

    val selectedStrategy = if (leftSize <= broadcastThreshold || rightSize <= broadcastThreshold) {
      Plan.JoinStrategy.Broadcast
    } else if (query.conf.enableSortMergeJoin) {
      Plan.JoinStrategy.SortMerge
    } else {
      Plan.JoinStrategy.ShuffleHash
    }

    logger.info(
      s"Auto-selected join strategy: $selectedStrategy (leftSize=$leftSize, rightSize=$rightSize, threshold=$broadcastThreshold)",
    )
    selectedStrategy
  }

  /**
   * Estimate the size of a shuffle dataset for join strategy selection.
   */
  private def estimateShuffleSize(shuffleId: ShuffleId): Long = {
    val numPartitions = shuffle.partitionCount(shuffleId)
    (0 until numPartitions).map { partitionId =>
      val partition = shuffle.readPartition[Any, Any](shuffleId, PartitionId(partitionId))
      partition.data.size.toLong
    }.sum
  }

  /**
   * Execute broadcast-hash join by broadcasting the smaller dataset.
   */
  @SuppressWarnings(
    Array("org.wartremover.warts.AsInstanceOf", "org.wartremover.warts.Any"),
  )
  def executeBroadcastHashJoin(
      leftShuffleId: ShuffleId,
      rightShuffleId: ShuffleId,
      numPartitions: Int,
  ): Seq[Partition[_]] = {
    val leftSize = estimateShuffleSize(leftShuffleId)
    val rightSize = estimateShuffleSize(rightShuffleId)

    if (leftSize <= rightSize) {
      // Broadcast left side, iterate over right side
      val leftData = (0 until numPartitions).flatMap { partitionId =>
        shuffle.readPartition[Any, Any](leftShuffleId, PartitionId(partitionId)).data
      }
      val broadcastId = query.broadcast.broadcast(leftData)
      val broadcastData = query.broadcast.getBroadcast[(Any, Any)](broadcastId)
      val broadcastMap = indexByKey(broadcastData)
      val tasks = (0 until numPartitions).map { partitionId =>
        val rightLocalData: Seq[(Any, Any)] =
          shuffle.readPartition[Any, Any](rightShuffleId, PartitionId(partitionId)).data.toSeq
        Task.BroadcastHashJoinTask[Any, Any, Any](
          rightLocalData,
          broadcastMap,
          isRightLocal = true,
        )
      }
      // Erasure boundary: every task in the submission produces the stage's record type
      scheduler.submitWithRetry(tasks, query.retryPolicy).asInstanceOf[Seq[Partition[_]]]
    } else {
      // Broadcast right side, iterate over left side
      val rightData = (0 until numPartitions).flatMap { partitionId =>
        shuffle.readPartition[Any, Any](rightShuffleId, PartitionId(partitionId)).data
      }
      val broadcastId = query.broadcast.broadcast(rightData)
      val broadcastData = query.broadcast.getBroadcast[(Any, Any)](broadcastId)
      val broadcastMap = indexByKey(broadcastData)
      val tasks = (0 until numPartitions).map { partitionId =>
        val leftLocalData: Seq[(Any, Any)] =
          shuffle.readPartition[Any, Any](leftShuffleId, PartitionId(partitionId)).data.toSeq
        Task.BroadcastHashJoinTask[Any, Any, Any](
          leftLocalData,
          broadcastMap,
          isRightLocal = false,
        )
      }
      // Erasure boundary: every task in the submission produces the stage's record type
      scheduler.submitWithRetry(tasks, query.retryPolicy).asInstanceOf[Seq[Partition[_]]]
    }
  }

  /**
   * Execute sort-merge join by sorting both sides before merging.
   */
  @SuppressWarnings(
    Array("org.wartremover.warts.AsInstanceOf", "org.wartremover.warts.Any"),
  )
  def executeSortMergeJoin(
      leftShuffleId: ShuffleId,
      rightShuffleId: ShuffleId,
      numPartitions: Int,
  ): Seq[Partition[_]] = {
    // For sort-merge join, we need to ensure data is sorted by key within each partition
    val tasks = (0 until numPartitions).map { partitionId =>
      val leftData: Seq[(Any, Any)] =
        shuffle.readPartition[Any, Any](leftShuffleId, PartitionId(partitionId)).data.toSeq
      val rightData: Seq[(Any, Any)] =
        shuffle.readPartition[Any, Any](rightShuffleId, PartitionId(partitionId)).data.toSeq

      // Use Any ordering for simplicity - in production would use proper key ordering
      @SuppressWarnings(Array("org.wartremover.warts.Any"))
      given Ordering[Any] = Ordering.fromLessThan((a, b) => a.hashCode() < b.hashCode())
      Task.SortMergeJoinTask[Any, Any, Any](leftData, rightData)
    }
    scheduler.submitWithRetry(tasks, query.retryPolicy).asInstanceOf[Seq[Partition[_]]]
  }

  /**
   * Execute shuffle-hash join (the original implementation).
   */
  @SuppressWarnings(
    Array("org.wartremover.warts.AsInstanceOf", "org.wartremover.warts.Any"),
  )
  def executeShuffleHashJoin(
      leftShuffleId: ShuffleId,
      rightShuffleId: ShuffleId,
      numPartitions: Int,
  ): Seq[Partition[_]] = {
    val tasks = (0 until numPartitions).map { partitionId =>
      val l: Seq[(Any, Any)] =
        shuffle.readPartition[Any, Any](leftShuffleId, PartitionId(partitionId)).data.toSeq
      val r: Seq[(Any, Any)] =
        shuffle.readPartition[Any, Any](rightShuffleId, PartitionId(partitionId)).data.toSeq
      Task.ShuffleHashJoinTask[Any, Any, Any](l, r)
    }
    scheduler.submitWithRetry(tasks, query.retryPolicy).asInstanceOf[Seq[Partition[_]]]
  }

  /**
   * Execute a shuffle-hash left outer join. Each partition groups both sides and keeps unmatched
   * left rows.
   */
  def executeShuffleHashLeftOuterJoin(
      leftShuffleId: ShuffleId,
      rightShuffleId: ShuffleId,
      numPartitions: Int,
  ): Seq[Partition[_]] =
    executeShuffleHashOuterJoin(
      leftShuffleId,
      rightShuffleId,
      numPartitions,
      Task.createShuffleHashLeftOuterJoinTask,
    )

  /**
   * Execute a shuffle-hash right outer join. Each partition groups both sides and keeps unmatched
   * right rows.
   */
  def executeShuffleHashRightOuterJoin(
      leftShuffleId: ShuffleId,
      rightShuffleId: ShuffleId,
      numPartitions: Int,
  ): Seq[Partition[_]] =
    executeShuffleHashOuterJoin(
      leftShuffleId,
      rightShuffleId,
      numPartitions,
      Task.createShuffleHashRightOuterJoinTask,
    )

  /**
   * Execute a shuffle-hash full outer join. Each partition groups both sides and keeps unmatched
   * rows from either side.
   */
  def executeShuffleHashFullOuterJoin(
      leftShuffleId: ShuffleId,
      rightShuffleId: ShuffleId,
      numPartitions: Int,
  ): Seq[Partition[_]] =
    executeShuffleHashOuterJoin(
      leftShuffleId,
      rightShuffleId,
      numPartitions,
      Task.createShuffleHashFullOuterJoinTask,
    )

  /**
   * Submit one shuffle-hash outer-join task per co-partitioned pair. The factory chooses left,
   * right, or full. Named erasure boundary: the shuffle read is `(Any, Any)` and the task result
   * is cast back to the stage's partition sequence.
   */
  @SuppressWarnings(
    Array("org.wartremover.warts.AsInstanceOf", "org.wartremover.warts.Any"),
  )
  private def executeShuffleHashOuterJoin[B](
      leftShuffleId: ShuffleId,
      rightShuffleId: ShuffleId,
      numPartitions: Int,
      makeTask: (Seq[(Any, Any)], Seq[(Any, Any)]) => RunnableTask[Any, B],
  ): Seq[Partition[_]] = {
    val tasks = (0 until numPartitions).map { partitionId =>
      val leftRows: Seq[(Any, Any)] =
        shuffle.readPartition[Any, Any](leftShuffleId, PartitionId(partitionId)).data.toSeq
      val rightRows: Seq[(Any, Any)] =
        shuffle.readPartition[Any, Any](rightShuffleId, PartitionId(partitionId)).data.toSeq
      makeTask(leftRows, rightRows)
    }
    scheduler.submitWithRetry(tasks, query.retryPolicy).asInstanceOf[Seq[Partition[_]]]
  }

  /** Groups broadcast rows by key. A null key is dropped and is not a probe match. */
  @SuppressWarnings(Array("org.wartremover.warts.Any"))
  private def indexByKey(rows: Iterable[(Any, Any)]): Map[Any, Seq[Any]] =
    NullKeys
      .drop(rows)
      .groupBy(_._1)
      .view
      .map { case (key, pairs) =>
        key -> pairs.map(_._2).toSeq
      }
      .toMap
