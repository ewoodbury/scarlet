package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.internal.{Partition, PartitionId, Plan, ShuffleId}
import com.ewoodbury.scarlet.runtime.api.{RunnableTask, ShuffleService, TaskScheduler}
import com.ewoodbury.scarlet.runtime.{ScarletLogger, ScarletRuntime}

/**
 * Executor for handling different join strategies.
 *
 * Named erasure boundary: join tasks operate on co-partitioned shuffle reads whose record types
 * are erased in stage transport; task results are cast back to the partition sequence the stage
 * graph expects. Safe because every task in a submission produces the same record type as the
 * stage it belongs to.
 */
private[scarlet] final class JoinExecutor(query: QueryContext):

  private val logger = ScarletLogger.named("com.ewoodbury.scarlet.execution.JoinExecutor")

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

    logger.debug(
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
   *
   * A tie broadcasts the left side. The probe is local, and `isRightLocal` is true only when that
   * probe is the right side.
   */
  def executeBroadcastHashJoin(
      leftShuffleId: ShuffleId,
      rightShuffleId: ShuffleId,
      numPartitions: Int,
  ): Seq[Partition[?]] = {
    val leftSize = estimateShuffleSize(leftShuffleId)
    val rightSize = estimateShuffleSize(rightShuffleId)
    if (leftSize <= rightSize) {
      broadcast(leftShuffleId, rightShuffleId, numPartitions, probeIsRight = true)
    } else {
      broadcast(rightShuffleId, leftShuffleId, numPartitions, probeIsRight = false)
    }
  }

  /**
   * Broadcast `buildShuffleId` and probe `probeShuffleId` one partition at a time.
   *
   * Named erasure boundary: the shuffle read is `(Any, Any)` and the task result is cast back to
   * the stage's partition sequence.
   */
  @SuppressWarnings(
    Array("org.wartremover.warts.AsInstanceOf", "org.wartremover.warts.Any"),
  )
  private def broadcast(
      buildShuffleId: ShuffleId,
      probeShuffleId: ShuffleId,
      numPartitions: Int,
      probeIsRight: Boolean,
  ): Seq[Partition[?]] = {
    val buildData = (0 until numPartitions).flatMap { partitionId =>
      shuffle.readPartition[Any, Any](buildShuffleId, PartitionId(partitionId)).data
    }
    // The collected build and its index map are retained for the whole join; reserve them
    // together, releasing when the join returns or task submission fails.
    query.memory.withReservation(buildBytes(buildData.size)) {
      val broadcastId = query.broadcast.broadcast(buildData)
      val broadcastMap = indexByKey(query.broadcast.getBroadcast[(Any, Any)](broadcastId))
      val tasks = (0 until numPartitions).map { partitionId =>
        val probeLocal: Seq[(Any, Any)] =
          shuffle.readPartition[Any, Any](probeShuffleId, PartitionId(partitionId)).data.toSeq
        Task.BroadcastHashJoinTask[Any, Any, Any](
          probeLocal,
          broadcastMap,
          isRightLocal = probeIsRight,
        )
      }
      scheduler.submitWithRetry(tasks, query.retryPolicy).asInstanceOf[Seq[Partition[?]]]
    }
  }

  /** Retained bytes of a collected broadcast build and its key index: 0 for an empty build. */
  private def buildBytes(rows: Int): Long =
    if (rows <= 0) then 0L
    else rows.toLong * 48L + 1024L

  /**
   * Execute sort-merge join by sorting both sides before merging.
   *
   * The ordering is hash code, not the key. Each partition builds its own.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Any"))
  def executeSortMergeJoin(
      leftShuffleId: ShuffleId,
      rightShuffleId: ShuffleId,
      numPartitions: Int,
  ): Seq[Partition[?]] =
    perPartition(
      leftShuffleId,
      rightShuffleId,
      numPartitions,
      (leftData, rightData) => {
        @SuppressWarnings(Array("org.wartremover.warts.Any"))
        given Ordering[Any] = Ordering.fromLessThan((a, b) => a.hashCode() < b.hashCode())
        Task.SortMergeJoinTask[Any, Any, Any](leftData, rightData)
      },
    )

  /** Execute shuffle-hash join (the original implementation). */
  def executeShuffleHashJoin(
      leftShuffleId: ShuffleId,
      rightShuffleId: ShuffleId,
      numPartitions: Int,
  ): Seq[Partition[?]] =
    perPartition(
      leftShuffleId,
      rightShuffleId,
      numPartitions,
      (leftData, rightData) => Task.ShuffleHashJoinTask[Any, Any, Any](leftData, rightData),
    )

  /**
   * Execute a shuffle-hash left outer join. Each partition groups both sides and keeps unmatched
   * left rows.
   */
  def executeShuffleHashLeftOuterJoin(
      leftShuffleId: ShuffleId,
      rightShuffleId: ShuffleId,
      numPartitions: Int,
  ): Seq[Partition[?]] =
    perPartition(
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
  ): Seq[Partition[?]] =
    perPartition(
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
  ): Seq[Partition[?]] =
    perPartition(
      leftShuffleId,
      rightShuffleId,
      numPartitions,
      Task.createShuffleHashFullOuterJoinTask,
    )

  /**
   * Submit one join task per co-partitioned pair. The factory chooses the task.
   *
   * Named erasure boundary: the shuffle read is `(Any, Any)` and the task result is cast back to
   * the stage's partition sequence.
   */
  @SuppressWarnings(
    Array("org.wartremover.warts.AsInstanceOf", "org.wartremover.warts.Any"),
  )
  private def perPartition[B](
      leftShuffleId: ShuffleId,
      rightShuffleId: ShuffleId,
      numPartitions: Int,
      makeTask: (Seq[(Any, Any)], Seq[(Any, Any)]) => RunnableTask[Any, B],
  ): Seq[Partition[?]] = {
    val tasks = (0 until numPartitions).map { partitionId =>
      val leftRows: Seq[(Any, Any)] =
        shuffle.readPartition[Any, Any](leftShuffleId, PartitionId(partitionId)).data.toSeq
      val rightRows: Seq[(Any, Any)] =
        shuffle.readPartition[Any, Any](rightShuffleId, PartitionId(partitionId)).data.toSeq
      makeTask(leftRows, rightRows)
    }
    scheduler.submitWithRetry(tasks, query.retryPolicy).asInstanceOf[Seq[Partition[?]]]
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
