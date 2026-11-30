package com.ewoodbury.scarlet.execution

import com.typesafe.scalalogging.StrictLogging

import com.ewoodbury.scarlet.core.*

/**
 * Executor for handling stage execution.
 *
 * Named erasure boundary: stages transport data as `Partition[_]`, and each wide-op handler casts
 * the transport partitions back to the record types its `WideOp` describes. Safe because the stage
 * graph is built from the same typed operations that the handlers dispatch on.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Any",
    "org.wartremover.warts.AsInstanceOf",
    "org.wartremover.warts.Equals",
  ),
)
final class StageExecutor(
    query: QueryContext,
    joinExecutor: JoinExecutor,
) extends StrictLogging:

  private val shuffle = query.shuffle
  private val scheduler = query.scheduler

  /**
   * Gets input partitions for a stage, returning them with a wildcard type `_`. This avoids
   * casting at the source, deferring it to the execution function.
   */
  def getInputPartitionsForStage(
      stageInfo: StageBuilder.StageInfo,
      stageResults: Map[StageId, Seq[Partition[_]]],
      stageToShuffleId: Map[StageId, ShuffleId],
  ): Seq[Partition[_]] = {
    stageInfo.inputSources.flatMap {
      case StageBuilder.SourceInput(partitions) =>
        partitions // No cast needed

      case StageBuilder.StageOutput(depStageId) =>
        // Read the already computed output of the dependent stage
        stageResults.getOrElse(depStageId, Seq.empty[Partition[_]])

      case StageBuilder.ShuffleInput(upstreamStageId, _side, numPartitions) =>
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
  def executeStage(
      stageInfo: StageBuilder.StageInfo,
      inputPartitions: Seq[Partition[_]],
      stageToShuffleId: Map[StageId, ShuffleId],
      stageResults: Map[StageId, Seq[Partition[_]]] = Map.empty,
  ): Seq[Partition[_]] = {
    stageInfo.wideOp match {
      case Some(op: WideColumnSortOp) =>
        WideOrderStages.sort(op, inputPartitions, op.fields, query)
      case Some(op: WideColumnLimitOp) =>
        WideOrderStages.limit(op, inputPartitions, op.fields)
      case Some(op: WideColumnJoinOp) if op.broadcast =>
        executeWideBroadcastJoin(op, stageInfo, stageResults)
      case _ if inputPartitions.isEmpty =>
        logger.warn(s"Stage ${stageInfo.id.toInt} has no input partitions")
        Seq.empty[Partition[_]]
      case _ if stageInfo.isShuffleStage =>
        executeShuffleStageTyped(stageInfo, inputPartitions, stageToShuffleId)
      case _ =>
        executeNarrowStageTyped(stageInfo, inputPartitions)
    }
  }

  /**
   * Type-safe execution of narrow stages using the Operation ADT.
   *
   * Wraps around the generic executeNarrowStage method, casting inputs to `Any`.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Any"))
  private def executeNarrowStageTyped(
      stageInfo: StageBuilder.StageInfo,
      inputPartitions: Seq[Partition[_]],
  ): Seq[Partition[_]] = {
    val anyPartitions = inputPartitions.asInstanceOf[Seq[Partition[Any]]]
    executeNarrowStage(stageInfo, anyPartitions)
  }

  /**
   * Type-safe execution of shuffle stages using operation-specific handlers.
   */
  private def executeShuffleStageTyped(
      stageInfo: StageBuilder.StageInfo,
      inputPartitions: Seq[Partition[_]],
      stageToShuffleId: Map[StageId, ShuffleId],
  ): Seq[Partition[_]] = {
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
      case Some(op: WideColumnGroupOp) =>
        executeWideGroupOperation(op, inputPartitions)
      case Some(op: WideColumnJoinOp) =>
        executeWideJoinOperation(op, stageInfo, stageToShuffleId)
      case Some(_: GroupByKeyWideOp) =>
        executeGroupByKeyOperation(inputPartitions)
      case Some(_: CountByKeyWideOp) =>
        executeCountByKeyOperation(inputPartitions)
      case Some(_: CountSumByKeyWideOp) =>
        executeCountSumByKeyOperation(inputPartitions)
      case Some(op: ExtremumByKeyWideOp) =>
        executeExtremumByKeyOperation(op, inputPartitions)
      case Some(_: CountSumByLongKeyWideOp) =>
        executeCountSumByLongKeyOperation(inputPartitions)
      case Some(_: CountSumByStringKeyWideOp) =>
        executeCountSumByStringKeyOperation(inputPartitions)
      case Some(_: CountSumByIntLongKeyWideOp) =>
        executeCountSumByIntLongKeyOperation(inputPartitions)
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
  ): Seq[Partition[_]] = {
    val tasks = partitions.map(partition => Task.StageTask(partition, stage))
    scheduler.submitWithRetry(tasks, query.retryPolicy).asInstanceOf[Seq[Partition[_]]]
  }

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
  ): Seq[Partition[_]] = {
    val (leftShuffleId, rightShuffleId, numPartitions) =
      resolveBinaryShuffleInputs(stageInfo, stageToShuffleId, "Join")

    val strategy =
      joinOp.meta.joinStrategy.getOrElse(
        joinExecutor.selectJoinStrategy(leftShuffleId, rightShuffleId),
      )

    logger.info(s"Using join strategy: $strategy for stage ${stageInfo.id.toInt}")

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
      run: (ShuffleId, ShuffleId, Int) => Seq[Partition[_]],
  ): Seq[Partition[_]] = {
    val (leftShuffleId, rightShuffleId, numPartitions) =
      resolveBinaryShuffleInputs(stageInfo, stageToShuffleId, operationName)
    logger.info(s"Using $operationName for stage ${stageInfo.id.toInt}")
    run(leftShuffleId, rightShuffleId, numPartitions)
  }

  /**
   * Local sort of each range-partitioned `(sortKey, element)` partition. Concatenating the results
   * in partition order is globally ordered; there is no driver-side merge.
   */
  private def executeSortByOperation[A, S](
      sortBy: SortByWideOp[A, S],
      inputPartitions: Seq[Partition[_]],
  ): Seq[Partition[_]] = {
    val typedPartitions = inputPartitions.asInstanceOf[Seq[Partition[(S, A)]]]
    executePerPartition(typedPartitions, Stage.sortLocal[S, A](sortBy.meta.ordering))
  }

  /**
   * Per-partition wide join of already hash-shuffled slices. Each co-partition is probed on its
   * own. The driver merges output rows by the probe's first-seen index.
   */
  private def executeWideJoinOperation(
      op: WideColumnJoinOp,
      stageInfo: StageBuilder.StageInfo,
      stageToShuffleId: Map[StageId, ShuffleId],
  ): Seq[Partition[_]] = {
    val (leftShuffleId, rightShuffleId, numPartitions) =
      resolveBinaryShuffleInputs(stageInfo, stageToShuffleId, "WideJoin")
    val leftParts = (0 until numPartitions).map { index =>
      shuffle.readPartition[Any, Any](leftShuffleId, PartitionId(index))
    }
    val rightParts = (0 until numPartitions).map { index =>
      shuffle.readPartition[Any, Any](rightShuffleId, PartitionId(index))
    }
    val rightFields = WideJoinStages.schemaOf(rightParts, op.rightFields)
    val tasks = leftParts.zip(rightParts).map { (left, right) =>
      WideJoinStages.probeTask(
        op,
        left,
        WideJoinStages.rightRows(right, rightFields).toVector,
        rightFields,
      )
    }
    val folded = scheduler.submitWithRetry(tasks, query.retryPolicy)
    WideJoinStages.mergeSlices(op, folded)
  }

  /**
   * Broadcast join: keep the left child's partitions, gather the right child, encode the build
   * (batch plus hash table) once, and probe each left partition as a task.
   */
  private def executeWideBroadcastJoin(
      op: WideColumnJoinOp,
      stageInfo: StageBuilder.StageInfo,
      stageResults: Map[StageId, Seq[Partition[_]]],
  ): Seq[Partition[_]] = {
    val (leftParts, rightParts) = WideJoinStages.broadcastInputs(stageInfo, stageResults)
    val rightFields = WideJoinStages.schemaOf(rightParts, op.rightFields)
    val build = WideJoinStages.prepareBuild(op, rightParts, rightFields)
    val broadcastId = query.broadcast.broadcast(Seq(build))
    val shared = query.broadcast.getBroadcast[WideJoinStages.SharedBuild](broadcastId) match
      case Seq(one) => one
      case other =>
        throw new IllegalStateException(
          s"expected one broadcast build, found ${other.size} entries",
        )
    val tasks = WideJoinStages.broadcastTasks(op, leftParts, shared)
    val folded = scheduler.submitWithRetry(tasks, query.retryPolicy)
    WideJoinStages.mergeSlices(op, folded)
  }

  /**
   * Per-partition wide group of already hash-shuffled slices, then a driver merge in first-seen
   * order. Empty keyed slices emit nothing; an empty global group is emitted once on the driver.
   */
  private def executeWideGroupOperation(
      op: WideColumnGroupOp,
      inputPartitions: Seq[Partition[_]],
  ): Seq[Partition[_]] = {
    val fields =
      if op.fields.nonEmpty then op.fields
      else WideColumnExchange.fieldsOf(inputPartitions).getOrElse(Vector.empty[ColumnField])
    val folded = executePerPartition(
      inputPartitions.asInstanceOf[Seq[Partition[Any]]],
      WideGroupStages.sliceStage(op, query),
    )
    WideGroupStages.mergeSlices(op, folded, fields)
  }

  /**
   * Per-partition groupByKey. Input partitions are already key-hashed, so this is the same
   * operator as the shuffle-bypass path.
   */
  private def executeGroupByKeyOperation(
      inputPartitions: Seq[Partition[_]],
  ): Seq[Partition[_]] = {
    val typedPartitions = inputPartitions.asInstanceOf[Seq[Partition[(Any, Any)]]]
    executePerPartition(typedPartitions, Stage.groupByKeyLocal[Any, Any])
  }

  /**
   * Per-partition countByKey. Input partitions are already key-hashed, so this is the same
   * operator as the shuffle-bypass path. The value is not read.
   */
  private def executeCountByKeyOperation(
      inputPartitions: Seq[Partition[_]],
  ): Seq[Partition[_]] = {
    val typedPartitions = inputPartitions.asInstanceOf[Seq[Partition[(Any, Any)]]]
    executePerPartition(typedPartitions, Stage.countByKeyLocal[Any, Any])
  }

  /**
   * Per-partition count and sum. Input partitions are already key-hashed, so this is the same
   * operator as the shuffle-bypass path.
   */
  private def executeCountSumByKeyOperation(
      inputPartitions: Seq[Partition[_]],
  ): Seq[Partition[_]] = {
    val typedPartitions = inputPartitions.asInstanceOf[Seq[Partition[(Any, Any)]]]
    executePerPartition(typedPartitions, Stage.countSumByKeyLocal)
  }

  /** Per-partition min or max. Input partitions are already key-hashed. */
  private def executeExtremumByKeyOperation(
      op: ExtremumByKeyWideOp,
      inputPartitions: Seq[Partition[_]],
  ): Seq[Partition[_]] = {
    val typedPartitions = inputPartitions.asInstanceOf[Seq[Partition[(Any, Any)]]]
    executePerPartition(typedPartitions, Stage.extremumByKeyLocal(op.minimum))
  }

  /** Per-partition count and sum of `(Long, Long)`. Input partitions are already key-hashed. */
  private def executeCountSumByLongKeyOperation(
      inputPartitions: Seq[Partition[_]],
  ): Seq[Partition[_]] = {
    val typedPartitions = inputPartitions.asInstanceOf[Seq[Partition[(Any, Any)]]]
    executePerPartition(typedPartitions, Stage.countSumByLongKeyLocal)
  }

  /** Per-partition count and sum of `(String, Int)`. Input partitions are already key-hashed. */
  private def executeCountSumByStringKeyOperation(
      inputPartitions: Seq[Partition[_]],
  ): Seq[Partition[_]] = {
    val typedPartitions = inputPartitions.asInstanceOf[Seq[Partition[(Any, Any)]]]
    executePerPartition(typedPartitions, Stage.countSumByStringKeyLocal)
  }

  /** Per-partition count and sum of `(Int, Long)`. Input partitions are already key-hashed. */
  private def executeCountSumByIntLongKeyOperation(
      inputPartitions: Seq[Partition[_]],
  ): Seq[Partition[_]] = {
    val typedPartitions = inputPartitions.asInstanceOf[Seq[Partition[(Any, Any)]]]
    executePerPartition(typedPartitions, Stage.countSumByIntLongKeyLocal)
  }

  /**
   * Per-partition reduceByKey. Named erasure boundary: stage transport erases record types, but V
   * is known from ReduceByKeyWideOp; only values reach the typed reduce function.
   */
  private def executeReduceByKeyOperation[V](
      reduceByKey: ReduceByKeyWideOp[V],
      inputPartitions: Seq[Partition[_]],
  ): Seq[Partition[_]] = {
    val typedPartitions = inputPartitions.asInstanceOf[Seq[Partition[(Any, V)]]]
    executePerPartition(
      typedPartitions,
      Stage.reduceByKeyLocal[Any, V](reduceByKey.meta.reduceFunc),
    )
  }

  /**
   * Per-partition cogroup of co-located left/right shuffle partitions.
   */
  private def executeCoGroupOperation(
      stageInfo: StageBuilder.StageInfo,
      stageToShuffleId: Map[StageId, ShuffleId],
  ): Seq[Partition[_]] = {
    val (leftShuffleId, rightShuffleId, numPartitions) =
      resolveBinaryShuffleInputs(stageInfo, stageToShuffleId, "Cogroup")
    val tasks = (0 until numPartitions).map { partitionId =>
      val leftData =
        shuffle.readPartition[Any, Any](leftShuffleId, PartitionId(partitionId)).data.toSeq
      val rightData =
        shuffle.readPartition[Any, Any](rightShuffleId, PartitionId(partitionId)).data.toSeq
      Task.createCogroupTask[Any, Any, Any](leftData, rightData)
    }
    scheduler.submitWithRetry(tasks, query.retryPolicy).asInstanceOf[Seq[Partition[_]]]
  }

  /**
   * Type-safe handler for repartition operations.
   */
  private def executeRepartitionOperation(
      inputPartitions: Seq[Partition[_]],
  ): Seq[Partition[_]] = {
    val typed = inputPartitions.asInstanceOf[Seq[Partition[(Any, Unit)]]]
    val out = typed.map { p => Partition(p.data.iterator.map(_._1).toList) }
    out
  }

  /**
   * Per-partition distinct. The shuffle writer already hashed by element and deduped each mapper
   * partition, so a value that arrived from two mappers meets in one partition and is kept once.
   */
  private def executeDistinctOperation(
      inputPartitions: Seq[Partition[_]],
  ): Seq[Partition[_]] = {
    val typed = inputPartitions.asInstanceOf[Seq[Partition[(Any, Any)]]]
    val elements = typed.map { partition =>
      Partition(partition.data.iterator.map(_._1).toList)
    }
    executePerPartition(elements, Stage.distinct[Any])
  }

  /**
   * Executes a narrow transformation stage. Now generic for input (T) and output (U) types.
   */
  private def executeNarrowStage[A, B](
      stageInfo: StageBuilder.StageInfo,
      inputPartitions: Seq[Partition[A]],
  ): Seq[Partition[_]] = {
    executePerPartition(inputPartitions, stageInfo.stage.asInstanceOf[Stage[A, B]])
  }
