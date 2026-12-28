package com.ewoodbury.scarlet.execution

import java.util.concurrent.atomic.AtomicInteger

import com.ewoodbury.scarlet.core.internal.Partition
import com.ewoodbury.scarlet.core.{MemoryLimitExceededException, QueryOptions}
import com.ewoodbury.scarlet.runtime.ScarletLogger
import com.ewoodbury.scarlet.runtime.api.RunnableTask

/**
 * A Task represents a unit of computation that can be run on an executor. It operates on a single
 * input partition to produce a single output partition.
 */
private[scarlet] sealed trait Task[A, B] extends RunnableTask[A, B]:
  def partition: Partition[A]
  def run(): Partition[B]

private[scarlet] object Task:
  private val logger = ScarletLogger.named("com.ewoodbury.scarlet.execution.Task")
  private val sortMergeJoinRuns = new AtomicInteger

  /** Clears [[sortMergeJoinRunsForTest]]. */
  private[execution] def resetSortMergeJoinRunsForTest(): Unit =
    sortMergeJoinRuns.set(0)

  /** Times [[SortMergeJoinTask.run]] has been entered since the last reset. */
  private[execution] def sortMergeJoinRunsForTest: Int = sortMergeJoinRuns.get

  /**
   * Refuses a join or cogroup working set that exceeds `memoryLimitBytes`. The query's
   * `MemoryAccount` is not visible on a task thread (`WorkerLocals` carries only the options), so
   * the bound is enforced against [[QueryOptions.current]] here, not shared with the query
   * account. An empty input estimates zero and succeeds under any limit. No limit keeps today's
   * behavior.
   */
  private def checkWorkingSet(records: Int, copies: Int): Unit =
    val estimate = records.toLong * 32L * copies.toLong
    QueryOptions.current.memoryLimitBytes.foreach { limit =>
      if estimate > limit then throw new MemoryLimitExceededException(limit, estimate)
    }

  /** Creates a shuffle-hash left outer join task. */
  def createShuffleHashLeftOuterJoinTask[K, L, R](
      leftData: Seq[(K, L)],
      rightData: Seq[(K, R)],
  ): ShuffleHashLeftOuterJoinTask[K, L, R] = ShuffleHashLeftOuterJoinTask(leftData, rightData)

  /** Creates a shuffle-hash right outer join task. */
  def createShuffleHashRightOuterJoinTask[K, L, R](
      leftData: Seq[(K, L)],
      rightData: Seq[(K, R)],
  ): ShuffleHashRightOuterJoinTask[K, L, R] = ShuffleHashRightOuterJoinTask(leftData, rightData)

  /** Creates a shuffle-hash full outer join task. */
  def createShuffleHashFullOuterJoinTask[K, L, R](
      leftData: Seq[(K, L)],
      rightData: Seq[(K, R)],
  ): ShuffleHashFullOuterJoinTask[K, L, R] = ShuffleHashFullOuterJoinTask(leftData, rightData)

  /** Creates a per-partition cogroup task over two co-partitioned inputs. */
  def createCogroupTask[K, L, R](
      leftData: Seq[(K, L)],
      rightData: Seq[(K, R)],
  ): CogroupTask[K, L, R] = CogroupTask(leftData, rightData)

  /** A task that executes a complete stage (chain of narrow transformations) on a partition. */
  case class StageTask[A, B](
      partition: Partition[A],
      stage: Stage[A, B],
  ) extends Task[A, B]:
    override def run(): Partition[B] = {
      logger.debug(s"[${Thread.currentThread().getName}] StageTask on partition")
      stage.execute(partition)
    }

  /**
   * A per-partition cogroup task over two co-partitioned inputs. Includes keys present on either
   * side, with an empty sequence for a missing side. A null key is dropped and does not form a
   * group.
   */
  final case class CogroupTask[K, L, R](
      leftData: Seq[(K, L)],
      rightData: Seq[(K, R)],
  ) extends RunnableTask[Any, (K, (Iterable[L], Iterable[R]))]:
    override def run(): Partition[(K, (Iterable[L], Iterable[R]))] = {
      logger.debug(s"[${Thread.currentThread().getName}] CogroupTask on partition")
      checkWorkingSet(leftData.size + rightData.size, 2)
      val leftGrouped = NullKeys.drop(leftData).groupMap(_._1)(_._2)
      val rightGrouped = NullKeys.drop(rightData).groupMap(_._1)(_._2)
      val result = (leftGrouped.keySet union rightGrouped.keySet).iterator.map { key =>
        (
          key,
          (
            leftGrouped.getOrElse(key, Seq.empty[L]),
            rightGrouped.getOrElse(key, Seq.empty[R]),
          ),
        )
      }.toSeq
      Partition(result)
    }

  /**
   * A per-partition shuffle-hash inner join task that joins two co-partitioned inputs. A null key
   * is dropped on both sides and does not match.
   */
  final case class ShuffleHashJoinTask[K, L, R](
      leftData: Seq[(K, L)],
      rightData: Seq[(K, R)],
  ) extends RunnableTask[Any, (K, (L, R))]:
    override def run(): Partition[(K, (L, R))] = {
      logger.debug(s"[${Thread.currentThread().getName}] ShuffleHashJoinTask on partition")
      checkWorkingSet(leftData.size + rightData.size, 2)

      // Build hash maps for both sides to avoid unsafe casting
      val leftGrouped = NullKeys.drop(leftData).groupBy(_._1).view.mapValues(_.map(_._2)).toMap
      val rightGrouped =
        NullKeys.drop(rightData).groupBy(_._1).view.mapValues(_.map(_._2).toSeq).toMap

      // Find all common keys and perform cross product
      val commonKeys = leftGrouped.keySet.intersect(rightGrouped.keySet)
      val result = for {
        key <- commonKeys.toSeq
        leftValue <- leftGrouped(key)
        rightValue <- rightGrouped(key)
      } yield (key, (leftValue, rightValue))

      Partition(result)
    }

  /**
   * A per-partition shuffle-hash left outer join. Matches emit the cartesian product. Each left
   * row whose key is absent on the right is emitted once with `None`. A null key never matches,
   * but a left row with a null key is still emitted with `None`.
   */
  final case class ShuffleHashLeftOuterJoinTask[K, L, R](
      leftData: Seq[(K, L)],
      rightData: Seq[(K, R)],
  ) extends RunnableTask[Any, (K, (L, Option[R]))]:
    override def run(): Partition[(K, (L, Option[R]))] = {
      logger.debug(
        s"[${Thread.currentThread().getName}] ShuffleHashLeftOuterJoinTask on partition",
      )
      val result = OuterJoinRows.emit[K, L, R, (K, (L, Option[R]))](
        leftData,
        rightData,
        onMatch = (key, leftValues, rightValues) =>
          for {
            leftValue <- leftValues
            rightValue <- rightValues
          } yield (key, (leftValue, Some(rightValue))),
        onLeftOnly = (key, leftValues) => leftValues.map(leftValue => (key, (leftValue, None))),
        onRightOnly = (_, _) => Seq.empty,
        onLeftNull = (key, leftValue) => Seq((key, (leftValue, None))),
        onRightNull = (_, _) => Seq.empty,
      )
      Partition(result)
    }

  /**
   * A per-partition shuffle-hash right outer join. Matches emit the cartesian product. Each right
   * row whose key is absent on the left is emitted once as `(key, (None, rightValue))`. A null key
   * never matches, but a right row with a null key is still emitted with `None`.
   */
  final case class ShuffleHashRightOuterJoinTask[K, L, R](
      leftData: Seq[(K, L)],
      rightData: Seq[(K, R)],
  ) extends RunnableTask[Any, (K, (Option[L], R))]:
    override def run(): Partition[(K, (Option[L], R))] = {
      logger.debug(
        s"[${Thread.currentThread().getName}] ShuffleHashRightOuterJoinTask on partition",
      )
      val result = OuterJoinRows.emit[K, L, R, (K, (Option[L], R))](
        leftData,
        rightData,
        onMatch = (key, leftValues, rightValues) =>
          for {
            leftValue <- leftValues
            rightValue <- rightValues
          } yield (key, (Some(leftValue), rightValue)),
        onLeftOnly = (_, _) => Seq.empty,
        onRightOnly =
          (key, rightValues) => rightValues.map(rightValue => (key, (None, rightValue))),
        onLeftNull = (_, _) => Seq.empty,
        onRightNull = (key, rightValue) => Seq((key, (None, rightValue))),
      )
      Partition(result)
    }

  /**
   * A per-partition shuffle-hash full outer join. Both sides are grouped with null keys dropped.
   * Matches emit the cartesian product as `(Some, Some)`. A key only on the left emits each left
   * row as `(Some, None)`. A key only on the right emits each right row as `(None, Some)`. Each
   * null-key row is emitted once, unmatched: a left null as `(Some(v), None)` and a right null as
   * `(None, Some(w))`.
   */
  final case class ShuffleHashFullOuterJoinTask[K, L, R](
      leftData: Seq[(K, L)],
      rightData: Seq[(K, R)],
  ) extends RunnableTask[Any, (K, (Option[L], Option[R]))]:
    override def run(): Partition[(K, (Option[L], Option[R]))] = {
      logger.debug(
        s"[${Thread.currentThread().getName}] ShuffleHashFullOuterJoinTask on partition",
      )
      val result = OuterJoinRows.emit[K, L, R, (K, (Option[L], Option[R]))](
        leftData,
        rightData,
        onMatch = (key, leftValues, rightValues) =>
          for {
            leftValue <- leftValues
            rightValue <- rightValues
          } yield (key, (Some(leftValue), Some(rightValue))),
        onLeftOnly =
          (key, leftValues) => leftValues.map(leftValue => (key, (Some(leftValue), None))),
        onRightOnly =
          (key, rightValues) => rightValues.map(rightValue => (key, (None, Some(rightValue)))),
        onLeftNull = (key, leftValue) => Seq((key, (Some(leftValue), None))),
        onRightNull = (key, rightValue) => Seq((key, (None, Some(rightValue)))),
      )
      Partition(result)
    }

  /**
   * A per-partition sort-merge inner join task that joins two sorted, co-partitioned inputs. A
   * null key is dropped on both sides before ordering, so it is not compared and does not match.
   */
  final case class SortMergeJoinTask[K, L, R](
      leftData: Seq[(K, L)],
      rightData: Seq[(K, R)],
  )(using keyOrdering: Ordering[K])
      extends RunnableTask[Any, (K, (L, R))]:
    override def run(): Partition[(K, (L, R))] = {
      val _ = sortMergeJoinRuns.incrementAndGet()
      logger.debug(s"[${Thread.currentThread().getName}] SortMergeJoinTask on partition")
      checkWorkingSet(leftData.size + rightData.size, 4)

      // Sort both sides by key if they're not already sorted. Null keys are dropped first.
      val sortedLeft = NullKeys.drop(leftData).toSeq.sortBy(_._1)
      val sortedRight = NullKeys.drop(rightData).toSeq.sortBy(_._1)

      // Group by key and perform cross product for matching keys
      val leftByKey = sortedLeft.groupBy(_._1).view.mapValues(_.map(_._2)).toMap
      val rightByKey = sortedRight.groupBy(_._1).view.mapValues(_.map(_._2)).toMap

      val result = for {
        (key, leftValues) <- leftByKey.toSeq
        rightValues <- rightByKey.get(key).toSeq
        leftValue <- leftValues
        rightValue <- rightValues
      } yield (key, (leftValue, rightValue))

      Partition(result)
    }

  /**
   * A broadcast-hash inner join task that joins a local partition with a broadcast dataset.
   *
   * Named erasure boundary: the task operates on erased (Any, Any) records because join sides
   * travel through the shuffle service; when the broadcast side is the join's left input the
   * values are re-typed at the tuple level. Safe because the caller broadcasts and reads the same
   * side consistently for a given join stage. A null key is dropped from the local rows. The
   * broadcast map is built without null keys, so a null key does not match.
   */
  final case class BroadcastHashJoinTask[K, L, R](
      localData: Seq[(K, L)],
      broadcastMap: Map[K, Seq[R]],
      isRightLocal: Boolean,
  ) extends RunnableTask[Any, (K, (L, R))]:
    @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
    override def run(): Partition[(K, (L, R))] = {
      logger.debug(s"[${Thread.currentThread().getName}] BroadcastHashJoinTask on partition")
      val result = NullKeys.drop(localData).iterator.flatMap { case (k, localValue) =>
        broadcastMap.getOrElse(k, Seq.empty[R]).iterator.map { broadcastValue =>
          if (isRightLocal) {
            // Local data is right side (R), broadcast is left side (L)
            // This is a type system limitation - we need the cast here
            (k, (broadcastValue.asInstanceOf[L], localValue.asInstanceOf[R]))
          } else {
            // Local data is left side (L), broadcast is right side (R) - this is the normal case
            (k, (localValue, broadcastValue))
          }
        }
      }
      Partition(IterUtil.iterableOf(result))
    }

end Task
