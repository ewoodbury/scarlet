package com.ewoodbury.scarlet.execution

import com.typesafe.scalalogging.StrictLogging

import com.ewoodbury.scarlet.core.{Partition, ShuffleId, StageId}

/**
 * Why a stage's output was written to the shuffle service. Kept with the shuffle id so the write
 * policy is inspectable and testable rather than implicit in control flow.
 */
sealed trait ShuffleWriteReason

object ShuffleWriteReason:

  /**
   * Selects the write reason for a stage whose dependents include shuffle stages. A distinct
   * dependent hashes the element and cannot share that write. SortBy wins among the rest
   * regardless of dependent order because range partitioning is the only scheme change; among
   * those, partitionBy (key-hash into its own count) beats repartition/coalesce; then a combine
   * write if every dependent is the same reduceByKey; otherwise the default keyed write.
   */
  private[execution] def forDependents(
      shuffleDependents: Seq[StageBuilder.StageInfo],
  ): ShuffleWriteReason =
    wideGroupWrite(shuffleDependents)
      .orElse(wideJoinWrite(shuffleDependents))
      .orElse(distinctWrite(shuffleDependents))
      .getOrElse {
        val wideOps = shuffleDependents.flatMap(_.wideOp)
        if (wideOps.exists(_.isInstanceOf[SortByWideOp[_, _]])) DownstreamSortBy
        else {
          // Filter by type first: collectFirst across case alternatives would pick whichever
          // dependent comes first in iteration order, not the highest-priority type
          val partitionBy = wideOps.collectFirst { case op: PartitionByWideOp =>
            DownstreamPartitionBy(op.meta.numPartitions)
          }
          val repartition = wideOps.collectFirst {
            case op: RepartitionWideOp => DownstreamRepartition(op.meta.numPartitions)
            case op: CoalesceWideOp => DownstreamRepartition(op.meta.numPartitions)
          }
          partitionBy
            .orElse(repartition)
            .orElse(reduceByKeyCombine(shuffleDependents))
            .getOrElse(DownstreamShuffle)
        }
      }

  /**
   * Element-hash write when every dependent is `distinct` at one width. A mixed diamond throws:
   * the other dependent does not read `(element, ())` pairs.
   */
  /**
   * Keyed write of wide rows hashed by the group columns. A mixed diamond throws: the other
   * dependent does not read those `(key, WideRow)` pairs.
   */
  private def wideGroupWrite(
      shuffleDependents: Seq[StageBuilder.StageInfo],
  ): Option[ShuffleWriteReason] = {
    val groupOps = shuffleDependents.flatMap(_.wideOp).collect { case op: WideColumnGroupOp =>
      op
    }
    if groupOps.isEmpty then None
    else if shuffleDependents.forall(_.wideOp.exists(_.isInstanceOf[WideColumnGroupOp])) &&
      groupOps.map(_.meta.numPartitions).distinct.length == 1
    then Some(DownstreamWideGroup(groupOps.iterator.next()))
    else
      throw new IllegalStateException(
        "a wide group shuffle cannot share its write with another shuffle dependent",
      )
  }

  /**
   * Keyed write of wide rows hashed by the join key column on this side. A mixed diamond throws:
   * the other dependent does not read those `(key, WideRow)` pairs.
   */
  private def wideJoinWrite(
      shuffleDependents: Seq[StageBuilder.StageInfo],
  ): Option[ShuffleWriteReason] = {
    val joinOps = shuffleDependents.flatMap(_.wideOp).collect { case op: WideColumnJoinOp =>
      op
    }
    if joinOps.isEmpty then None
    else if shuffleDependents.forall(_.wideOp.exists(_.isInstanceOf[WideColumnJoinOp])) &&
      joinOps.map(_.meta.numPartitions).distinct.length == 1
    then Some(DownstreamWideJoin(joinOps.iterator.next()))
    else
      throw new IllegalStateException(
        "a wide join shuffle cannot share its write with another shuffle dependent",
      )
  }

  private def distinctWrite(
      shuffleDependents: Seq[StageBuilder.StageInfo],
  ): Option[ShuffleWriteReason] = {
    val distinctOps = shuffleDependents.flatMap(_.wideOp).collect { case op: DistinctWideOp =>
      op
    }
    if distinctOps.isEmpty then None
    else if shuffleDependents.forall(_.wideOp.exists(_.isInstanceOf[DistinctWideOp])) &&
      distinctOps.map(_.meta.numPartitions).distinct.length == 1
    then
      // Non-empty: the width check above kept a single partition count.
      Some(DownstreamDistinct(distinctOps.iterator.next().meta.numPartitions))
    else
      throw new IllegalStateException(
        "a distinct shuffle cannot share its write with another shuffle dependent",
      )
  }

  /**
   * Combine-then-hash is only legal when every shuffle dependent is `ReduceByKeyWideOp` with the
   * same reduce function (reference equality). A mixed diamond (groupByKey + reduceByKey) must
   * write raw records so the groupByKey side still sees every value.
   */
  @SuppressWarnings(
    Array(
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Any",
      "org.wartremover.warts.Equals",
    ),
  )
  private def reduceByKeyCombine(
      shuffleDependents: Seq[StageBuilder.StageInfo],
  ): Option[ShuffleWriteReason] = {
    // A shuffle dependent with wideOp = None fails this check and falls through to a raw keyed
    // write. That is intentional: combine is only legal when every dependent is a typed reduce.
    val everyDependentIsReduceByKey =
      shuffleDependents.nonEmpty &&
        shuffleDependents.forall(_.wideOp.exists(_.isInstanceOf[ReduceByKeyWideOp[_]]))
    if !everyDependentIsReduceByKey then None
    else {
      val reduceOps = shuffleDependents.flatMap(_.wideOp).collect {
        case op: ReduceByKeyWideOp[_] => op
      }
      reduceOps.headOption.flatMap { first =>
        val canonical: AnyRef = first.meta.reduceFunc
        if reduceOps.forall(op => (op.meta.reduceFunc: AnyRef) eq canonical) then
          // Named erasure: V is existential on ReduceByKeyWideOp[_]; the functions are the same
          // reference, so the runtime shape (V, V) => V is identical for every dependent.
          // Width: all ReduceByKeyWideOp nodes today take defaultShufflePartitions at build
          // time, so first.meta.numPartitions matches every dependent's ShuffleInput width.
          // If that ever diverges, the write would use this count while a later dependent
          // still reads its own meta.numPartitions.
          Some(
            DownstreamReduceByKey(
              first.meta.numPartitions,
              first.meta.reduceFunc.asInstanceOf[(Any, Any) => Any],
            ),
          )
        else None
      }
    }
  }

  /** A downstream stage reads this output through a shuffle boundary. */
  case object DownstreamShuffle extends ShuffleWriteReason

  /** A downstream wide group reads this output, hashed by the group key columns. */
  final case class DownstreamWideGroup(op: WideColumnGroupOp) extends ShuffleWriteReason

  /** A downstream wide join reads this output, hashed by that side's join key. */
  final case class DownstreamWideJoin(op: WideColumnJoinOp) extends ShuffleWriteReason

  /** A downstream sortBy range-partitions this output to preserve global order. */
  case object DownstreamSortBy extends ShuffleWriteReason

  /** A downstream partitionBy reads this output; written key-hashed into its target count. */
  final case class DownstreamPartitionBy(numPartitions: Int) extends ShuffleWriteReason

  /** A downstream repartition/coalesce reads this output; written into its target count. */
  final case class DownstreamRepartition(numPartitions: Int) extends ShuffleWriteReason

  /**
   * Every shuffle dependent is the same `reduceByKey`; mapper partitions are locally reduced
   * before the keyed shuffle write. Named erasure: the reduce function is `(V, V) => V` at the
   * WideOp; V is recovered at the shuffle-write boundary.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Any"))
  final case class DownstreamReduceByKey(
      numPartitions: Int,
      reduceFunc: (Any, Any) => Any,
  ) extends ShuffleWriteReason

  /**
   * Every shuffle dependent is `distinct`. The writer hashes the element into this many
   * partitions.
   */
  final case class DownstreamDistinct(numPartitions: Int) extends ShuffleWriteReason

/**
 * Planner for coordinating stage execution.
 */
final class ExecutionPlanner(
    stageExecutor: StageExecutor,
    shuffleHandler: ShuffleHandler,
) extends StrictLogging:

  /**
   * Iterates through the stages in topological order, executing each and materializing shuffle
   * outputs when needed. Returns a map of stage results.
   */
  def runStages(
      stageGraph: StageBuilder.StageGraph,
      executionOrder: List[StageId],
  ): Map[StageId, Seq[Partition[_]]] = {
    val (stageResults, _) =
      executionOrder.foldLeft(
        (Map.empty[StageId, Seq[Partition[_]]], Map.empty[StageId, ShuffleId]),
      ) { case ((stageResults, shuffleMappings), stageId) =>
        val stageInfo = stageGraph.stages(stageId)
        logger.info(s"ExecutionPlanner: executing stage ${stageId.toInt}")
        val inputPartitions =
          stageExecutor.getInputPartitionsForStage(stageInfo, stageResults, shuffleMappings)
        val results =
          stageExecutor.executeStage(stageInfo, inputPartitions, shuffleMappings, stageResults)
        val updatedMappings = writeShuffleIfNeeded(stageInfo, results, stageGraph) match {
          case Some((shuffleId, _)) => shuffleMappings + (stageInfo.id -> shuffleId)
          case None => shuffleMappings
        }
        (stageResults + (stageId -> results), updatedMappings)
      }
    stageResults
  }

  /**
   * Persists this stage's output to the shuffle service if any dependent stage is a shuffle stage.
   * [[ShuffleWriteReason.forDependents]] picks the write. A distinct dependent hashes the element
   * and refuses to share that write. Sort wins among the remaining reasons because it is the only
   * one that changes the partitioning scheme (range instead of hash).
   */
  private def writeShuffleIfNeeded(
      stageInfo: StageBuilder.StageInfo,
      results: Seq[Partition[_]],
      stageGraph: StageBuilder.StageGraph,
  ): Option[(ShuffleId, ShuffleWriteReason)] = {
    val dependentStages: Iterable[StageId] =
      stageGraph.dependencies.filter(_._2.contains(stageInfo.id)).keys

    val shuffleDependents: Seq[StageBuilder.StageInfo] =
      dependentStages
        .map(depStageId => stageGraph.stages(depStageId))
        .filter(_.isShuffleStage)
        .toSeq

    if (shuffleDependents.isEmpty) None
    else {
      val reason: ShuffleWriteReason = ShuffleWriteReason.forDependents(shuffleDependents)
      logger.debug(s"Shuffle write for stage ${stageInfo.id.toInt}: $reason")
      val shuffleId: ShuffleId = reason match {
        case ShuffleWriteReason.DownstreamSortBy =>
          val dep = shuffleDependents
            .find(_.wideOp.exists(_.isInstanceOf[SortByWideOp[_, _]]))
            .getOrElse(
              throw new IllegalStateException(
                "sortBy write reason selected without a sortBy dependent; this is unreachable " +
                  "by construction of ShuffleWriteReason.forDependents",
              ),
            )
          shuffleHandler.handleSortByRangePartitionedOutput(
            stageInfo,
            results,
            stageGraph,
            dep.id,
          )
        case ShuffleWriteReason.DownstreamPartitionBy(n) =>
          // Key-value data: write key-hashed into the partitionBy target count so the
          // partitionBy stage reads all of it and downstream bypasses stay correct
          shuffleHandler.handleKeyedOutput(stageInfo, results, n)
        case ShuffleWriteReason.DownstreamRepartition(n) =>
          shuffleHandler.handleRepartitionOrCoalesceOutput(stageInfo, results, n)
        case ShuffleWriteReason.DownstreamReduceByKey(n, reduceFunc) =>
          shuffleHandler.handleCombinedKeyedOutput(stageInfo, results, n, reduceFunc)
        case ShuffleWriteReason.DownstreamDistinct(n) =>
          shuffleHandler.handleDistinctOutput(stageInfo, results, n)
        case ShuffleWriteReason.DownstreamShuffle =>
          shuffleHandler.handleShuffleOutput(stageInfo, results)
        case ShuffleWriteReason.DownstreamWideGroup(op) =>
          shuffleHandler.handleWideGroupOutput(stageInfo, results, op)
        case ShuffleWriteReason.DownstreamWideJoin(op) =>
          shuffleHandler.handleWideJoinOutput(stageInfo, results, op, stageGraph)
      }
      Some((shuffleId, reason))
    }
  }
