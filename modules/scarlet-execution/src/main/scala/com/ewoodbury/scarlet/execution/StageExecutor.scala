package com.ewoodbury.scarlet.execution

import scala.annotation.unused

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*
import com.ewoodbury.scarlet.runtime.ScarletLogger

/**
 * Executor for handling stage execution.
 *
 * Named erasure boundary: stages transport data as `Partition[_]`, and each typed wide-op handler
 * casts the transport partitions back to the record types its `WideOp` describes. Safe because the
 * stage graph is built from the same typed operations that the handlers dispatch on.
 *
 * With `few`, the stages are the engine's own work on a few rows, which may run on this thread.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Any",
    "org.wartremover.warts.AsInstanceOf",
    "org.wartremover.warts.Equals",
  ),
)
private[scarlet] final class StageExecutor(
    query: QueryContext,
    joinExecutor: => JoinExecutor,
    few: Boolean,
):
  import StageExecutor.logger

  private val shuffle = query.shuffle
  private val scheduler = query.scheduler

  /**
   * Gets input partitions for a stage, returning them with a wildcard type `_`. This avoids
   * casting at the source, deferring it to the execution function.
   */
  def getInputPartitionsForStage(
      stageInfo: StageBuilder.StageInfo,
      stageResults: Map[StageId, Seq[Partition[?]]],
      stageToShuffleId: Map[StageId, ShuffleId],
  ): Seq[Partition[?]] = {
    stageInfo.inputSources.flatMap {
      case StageBuilder.SourceInput(partitions) =>
        partitions // No cast needed

      case StageBuilder.StageOutput(depStageId) =>
        // Read the already computed output of the dependent stage
        stageResults.getOrElse(depStageId, Seq.empty[Partition[?]])

      case StageBuilder.ShuffleInput(upstreamStageId, _, numPartitions) =>
        // Handle both single-input and multi-input shuffle operations uniformly
        val actualShuffleId = stageToShuffleId.getOrElse(
          upstreamStageId,
          throw new IllegalStateException(
            s"Missing shuffle id for upstream stage ${upstreamStageId.toInt} feeding stage ${stageInfo.id.toInt}",
          ),
        )
        (0 until numPartitions).map { partitionIdx =>
          shuffle.readPartition[Any, Any](actualShuffleId, PartitionId(partitionIdx))
        }
    }
  }

  /**
   * Executes a single stage using type-safe dispatch based on stage operations. Uses typed helpers
   * to eliminate unsafe casting and improve type safety.
   */
  @scala.annotation.nowarn("id=E235")
  def executeStage(
      stageInfo: StageBuilder.StageInfo,
      inputPartitions: Seq[Partition[?]],
      stageToShuffleId: Map[StageId, ShuffleId],
      @unused stageResults: Map[StageId, Seq[Partition[?]]] = Map.empty,
  ): Seq[Partition[?]] = {
    val queryId = query.queryId
    val stageId = stageInfo.id.toInt
    val shuffle = stageInfo.isShuffleStage
    val inputCount =
      if inputPartitions.isInstanceOf[StreamedPartitions] then 1
      else inputPartitions.size
    val recordStart = ScarletJfr.stageStartEnabled
    val recordEnd = ScarletJfr.stageEndEnabled
    val operation = if recordStart || recordEnd then stageOperation(stageInfo) else ""
    val started = if recordEnd then System.nanoTime() else 0L
    if recordStart then ScarletJfr.stageStart(queryId, stageId, shuffle, operation, inputCount)
    val result =
      try
        stageInfo.wideOp match {
          case _ if inputPartitions.isEmpty =>
            logger.warn(s"Stage ${stageInfo.id.toInt} has no input partitions")
            Seq.empty[Partition[?]]
          case _ if stageInfo.isShuffleStage =>
            executeShuffleStageTyped(stageInfo, inputPartitions, stageToShuffleId)
          case _ =>
            executeNarrowStageTyped(stageInfo, inputPartitions)
        }
      catch
        case failed: Throwable =>
          if recordEnd then
            ScarletJfr.stageEnd(
              queryId,
              stageId,
              shuffle,
              operation,
              inputCount,
              0,
              "failure",
              System.nanoTime() - started,
            )
          throw failed
    if recordEnd then
      ScarletJfr.stageEnd(
        queryId,
        stageId,
        shuffle,
        operation,
        inputCount,
        result.size,
        "success",
        System.nanoTime() - started,
      )
    result
  }

  /** The wide operation's class name for a shuffle stage, else narrow or source. */
  private def stageOperation(stageInfo: StageBuilder.StageInfo): String =
    stageInfo.wideOp match
      case Some(op) => op.getClass.getSimpleName
      case None if stageInfo.ops.nonEmpty => "narrow"
      case None => "source"

  /**
   * Type-safe execution of narrow stages using the Operation ADT.
   *
   * Wraps around the generic executeNarrowStage method, casting inputs to `Any`.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Any"))
  private def executeNarrowStageTyped(
      stageInfo: StageBuilder.StageInfo,
      inputPartitions: Seq[Partition[?]],
  ): Seq[Partition[?]] = {
    val anyPartitions = inputPartitions.asInstanceOf[Seq[Partition[Any]]]
    executeNarrowStage(stageInfo, anyPartitions)
  }

  /**
   * Type-safe execution of shuffle stages using operation-specific handlers.
   */
  private def executeShuffleStageTyped(
      stageInfo: StageBuilder.StageInfo,
      inputPartitions: Seq[Partition[?]],
      stageToShuffleId: Map[StageId, ShuffleId],
  ): Seq[Partition[?]] = {
    stageInfo.wideOp match {
      case Some(op: JoinWideOp) =>
        executeJoinOperation(stageInfo, op, stageToShuffleId)
      case Some(_: LeftOuterJoinWideOp) =>
        executeOuterJoinOperation(
          stageInfo,
          stageToShuffleId,
          "LeftOuterJoin",
          joinExecutor.executeShuffleHashLeftOuterJoin,
        )
      case Some(_: RightOuterJoinWideOp) =>
        executeOuterJoinOperation(
          stageInfo,
          stageToShuffleId,
          "RightOuterJoin",
          joinExecutor.executeShuffleHashRightOuterJoin,
        )
      case Some(_: FullOuterJoinWideOp) =>
        executeOuterJoinOperation(
          stageInfo,
          stageToShuffleId,
          "FullOuterJoin",
          joinExecutor.executeShuffleHashFullOuterJoin,
        )
      case Some(op: SortByWideOp[_, _]) =>
        executeSortByOperation(op, inputPartitions)
      case Some(_: GroupByKeyWideOp) =>
        executeGroupByKeyOperation(inputPartitions)
      case Some(_: CountByKeyWideOp) =>
        executeCountByKeyOperation(inputPartitions)
      case Some(_: CountSumByKeyWideOp) =>
        executeCountSumByKeyOperation(inputPartitions)
      case Some(op: ExtremumByKeyWideOp) =>
        executeExtremumByKeyOperation(op, inputPartitions)
      case Some(op: ReduceByKeyWideOp[_]) =>
        executeReduceByKeyOperation(op, inputPartitions)
      case Some(_: CoGroupWideOp) =>
        executeCoGroupOperation(stageInfo, stageToShuffleId)
      case Some(_: RepartitionWideOp) | Some(_: CoalesceWideOp) =>
        executeRepartitionOperation(inputPartitions)
      case Some(_: DistinctWideOp) =>
        executeDistinctOperation(inputPartitions)
      case Some(_: PartitionByWideOp) =>
        // Upstream wrote key-hashed (K, V) tuples; the partitioning already happened in the
        // shuffle write, so the stage itself is an identity pass-through
        inputPartitions
      case other =>
        throw new IllegalStateException(
          s"Stage ${stageInfo.id.toInt} has no executable wide operation (found: $other)",
        )
    }
  }

  /**
   * Submits one `StageTask` per input partition and returns results in input order. Shared by
   * narrow stages and by shuffle stages whose wide op is a per-partition local operator.
   */
  private def executePerPartition[A, B](
      partitions: Seq[Partition[A]],
      stage: Stage[A, B],
  ): Seq[Partition[?]] =
    val tasks = partitions.map(partition => Task.StageTask(partition, stage))
    val done =
      if few then scheduler.submitFew(tasks, query.retryPolicy)
      else scheduler.submitWithRetry(tasks, query.retryPolicy)
    done.asInstanceOf[Seq[Partition[?]]]

  /** The erased-cast form of [[executePerPartition]] for per-partition local operators. */
  private def executePerPartitionErased[A, B](
      inputPartitions: Seq[Partition[?]],
      stage: Stage[A, B],
  ): Seq[Partition[?]] =
    executePerPartition(inputPartitions.asInstanceOf[Seq[Partition[A]]], stage)

  /**
   * Resolves the left/right shuffle ids and partition count for a two-input shuffle stage.
   */
  private def resolveBinaryShuffleInputs(
      stageInfo: StageBuilder.StageInfo,
      stageToShuffleId: Map[StageId, ShuffleId],
      operationName: String,
  ): (ShuffleId, ShuffleId, Int) = {
    val shuffleInputs = stageInfo.inputSources.collect { case s: StageBuilder.ShuffleInput =>
      s
    }
    def requireSide(side: StageBuilder.Side): StageBuilder.ShuffleInput =
      shuffleInputs
        .find(_.side.contains(side))
        .getOrElse(
          throw new IllegalStateException(
            s"$operationName missing $side input for stage ${stageInfo.id.toInt}",
          ),
        )
    def requireShuffleId(input: StageBuilder.ShuffleInput): ShuffleId =
      stageToShuffleId.getOrElse(
        input.stageId,
        throw new IllegalStateException(
          s"Missing shuffle id for $operationName upstream stage ${input.stageId.toInt}",
        ),
      )
    val leftInput = requireSide(StageBuilder.Side.Left)
    val rightInput = requireSide(StageBuilder.Side.Right)
    (requireShuffleId(leftInput), requireShuffleId(rightInput), leftInput.numPartitions)
  }

  /**
   * Type-safe handler for join operations.
   */
  private def executeJoinOperation(
      stageInfo: StageBuilder.StageInfo,
      joinOp: JoinWideOp,
      stageToShuffleId: Map[StageId, ShuffleId],
  ): Seq[Partition[?]] = {
    val (leftShuffleId, rightShuffleId, numPartitions) =
      resolveBinaryShuffleInputs(stageInfo, stageToShuffleId, "Join")

    val strategy =
      joinOp.meta.joinStrategy.getOrElse(
        joinExecutor.selectJoinStrategy(leftShuffleId, rightShuffleId),
      )

    logger.debug(s"Using join strategy: $strategy for stage ${stageInfo.id.toInt}")

    strategy match {
      case Plan.JoinStrategy.Broadcast =>
        joinExecutor.executeBroadcastHashJoin(leftShuffleId, rightShuffleId, numPartitions)
      case Plan.JoinStrategy.SortMerge =>
        joinExecutor.executeSortMergeJoin(leftShuffleId, rightShuffleId, numPartitions)
      case Plan.JoinStrategy.ShuffleHash =>
        joinExecutor.executeShuffleHashJoin(leftShuffleId, rightShuffleId, numPartitions)
    }
  }

  /**
   * Outer join over co-partitioned shuffle inputs. Always the shuffle-hash task. The plan's
   * `joinStrategy` is ignored in this iteration: broadcast and sort-merge tasks are inner joins,
   * and this path does not select them.
   */
  private def executeOuterJoinOperation(
      stageInfo: StageBuilder.StageInfo,
      stageToShuffleId: Map[StageId, ShuffleId],
      operationName: String,
      run: (ShuffleId, ShuffleId, Int) => Seq[Partition[?]],
  ): Seq[Partition[?]] = {
    val (leftShuffleId, rightShuffleId, numPartitions) =
      resolveBinaryShuffleInputs(stageInfo, stageToShuffleId, operationName)
    logger.debug(s"Using $operationName for stage ${stageInfo.id.toInt}")
    run(leftShuffleId, rightShuffleId, numPartitions)
  }

  /**
   * Local sort of each range-partitioned `(sortKey, element)` partition. Concatenating the results
   * in partition order is globally ordered; there is no driver-side merge.
   */
  private def executeSortByOperation[A, S](
      sortBy: SortByWideOp[A, S],
      inputPartitions: Seq[Partition[?]],
  ): Seq[Partition[?]] = {
    executePerPartitionErased(inputPartitions, Stage.sortLocal[S, A](sortBy.meta.ordering))
  }

  /**
   * Per-partition groupByKey. Input partitions are already key-hashed, so this is the same
   * operator as the shuffle-bypass path.
   */
  private def executeGroupByKeyOperation(
      inputPartitions: Seq[Partition[?]],
  ): Seq[Partition[?]] = {
    executePerPartitionErased(inputPartitions, Stage.groupByKeyLocal[Any, Any])
  }

  /**
   * Per-partition countByKey. Input partitions are already key-hashed, so this is the same
   * operator as the shuffle-bypass path. The value is not read.
   */
  private def executeCountByKeyOperation(
      inputPartitions: Seq[Partition[?]],
  ): Seq[Partition[?]] = {
    executePerPartitionErased(inputPartitions, Stage.countByKeyLocal[Any, Any])
  }

  /**
   * Per-partition count and sum. Input partitions are already key-hashed, so this is the same
   * operator as the shuffle-bypass path.
   */
  private def executeCountSumByKeyOperation(
      inputPartitions: Seq[Partition[?]],
  ): Seq[Partition[?]] = {
    executePerPartitionErased(inputPartitions, Stage.countSumByKeyLocal)
  }

  /** Per-partition min or max. Input partitions are already key-hashed. */
  private def executeExtremumByKeyOperation(
      op: ExtremumByKeyWideOp,
      inputPartitions: Seq[Partition[?]],
  ): Seq[Partition[?]] = {
    executePerPartitionErased(inputPartitions, Stage.extremumByKeyLocal(op.minimum))
  }

  /**
   * Per-partition reduceByKey. Named erasure boundary: stage transport erases record types, but V
   * is known from ReduceByKeyWideOp; only values reach the typed reduce function.
   */
  private def executeReduceByKeyOperation[V](
      reduceByKey: ReduceByKeyWideOp[V],
      inputPartitions: Seq[Partition[?]],
  ): Seq[Partition[?]] = {
    executePerPartitionErased(
      inputPartitions,
      Stage.reduceByKeyLocal[Any, V](reduceByKey.meta.reduceFunc),
    )
  }

  /**
   * Per-partition cogroup of co-located left/right shuffle partitions.
   */
  private def executeCoGroupOperation(
      stageInfo: StageBuilder.StageInfo,
      stageToShuffleId: Map[StageId, ShuffleId],
  ): Seq[Partition[?]] = {
    val (leftShuffleId, rightShuffleId, numPartitions) =
      resolveBinaryShuffleInputs(stageInfo, stageToShuffleId, "Cogroup")
    val tasks = (0 until numPartitions).map { partitionId =>
      val leftData =
        shuffle.readPartition[Any, Any](leftShuffleId, PartitionId(partitionId)).data.toSeq
      val rightData =
        shuffle.readPartition[Any, Any](rightShuffleId, PartitionId(partitionId)).data.toSeq
      Task.createCogroupTask[Any, Any, Any](leftData, rightData)
    }
    val rows = tasks.foldLeft(0L) { (total, task) =>
      total + task.leftData.size.toLong + task.rightData.size.toLong
    }
    query.memory.withReservation(rows * 96L) {
      val done =
      if few then scheduler.submitFew(tasks, query.retryPolicy)
      else scheduler.submitWithRetry(tasks, query.retryPolicy)
    done.asInstanceOf[Seq[Partition[?]]]
    }
  }

  /**
   * Type-safe handler for repartition operations.
   */
  private def executeRepartitionOperation(
      inputPartitions: Seq[Partition[?]],
  ): Seq[Partition[?]] = {
    val typed = inputPartitions.asInstanceOf[Seq[Partition[(Any, Unit)]]]
    val rows = typed.foldLeft(0L) { (total, partition) => total + partition.data.size.toLong }
    query.memory.withReservation(rows * 64L) {
      typed.map { p => Partition(p.data.iterator.map(_._1).toList) }
    }
  }

  /**
   * Per-partition distinct. The shuffle writer already hashed by element and deduped each mapper
   * partition, so a value that arrived from two mappers meets in one partition and is kept once.
   */
  private def executeDistinctOperation(
      inputPartitions: Seq[Partition[?]],
  ): Seq[Partition[?]] = {
    val typed = inputPartitions.asInstanceOf[Seq[Partition[(Any, Any)]]]
    val rows = typed.foldLeft(0L) { (total, partition) => total + partition.data.size.toLong }
    query.memory.withReservation(rows * 64L) {
      val elements = typed.map { partition =>
        Partition(partition.data.iterator.map(_._1).toList)
      }
      executePerPartition(elements, Stage.distinct[Any])
    }
  }

  /**
   * Executes a narrow transformation stage. Now generic for input (T) and output (U) types.
   */
  private def executeNarrowStage[A, B](
      stageInfo: StageBuilder.StageInfo,
      inputPartitions: Seq[Partition[A]],
  ): Seq[Partition[?]] = {
    executePerPartition(inputPartitions, stageInfo.stage.asInstanceOf[Stage[A, B]])
  }

private object StageExecutor:
  private val logger = ScarletLogger.named("com.ewoodbury.scarlet.execution.StageExecutor")
