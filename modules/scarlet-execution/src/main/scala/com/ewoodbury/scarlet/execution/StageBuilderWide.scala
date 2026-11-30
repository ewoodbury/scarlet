package com.ewoodbury.scarlet.execution

import scala.collection.mutable

import com.ewoodbury.scarlet.core.{Plan, StageId, WideFields}

/**
 * Option B gather stages for wide sort and limit. The child stays a normal stage graph; the order
 * stage reads that [[StageBuilder.StageOutput]] and emits one partition. It is not a shuffle
 * write.
 */
@SuppressWarnings(Array("org.wartremover.warts.MutableDataStructures"))
private[execution] object StageBuilderWide:

  def attachSort(
      ctx: StageBuilder.BuildContext,
      plan: Plan.WideSortOp,
      builderMap: mutable.Map[StageId, StageBuilder.StageDraft],
      dependencies: mutable.Map[StageId, mutable.Set[StageId]],
  ): (StageId, Option[Plan[_]]) =
    attachGather(
      ctx,
      plan.source,
      WideColumnSortOp(
        plan.keys,
        WideFields
          .known(plan.source)
          .getOrElse(Vector.empty[com.ewoodbury.scarlet.core.ColumnField]),
      ),
      plan,
      builderMap,
      dependencies,
    )

  def attachGroup(
      ctx: StageBuilder.BuildContext,
      plan: Plan.WideGroupOp,
      builderMap: mutable.Map[StageId, StageBuilder.StageDraft],
      dependencies: mutable.Map[StageId, mutable.Set[StageId]],
  ): (StageId, Option[Plan[_]]) =
    val (sourceStageId, _) =
      StageBuilder.buildStagesFromPlan(ctx, plan.source, builderMap, dependencies)
    val n = ctx.query.conf.defaultShufflePartitions
    val fields = WideFields
      .known(plan.source)
      .getOrElse(Vector.empty[com.ewoodbury.scarlet.core.ColumnField])
    val wideOp = WideColumnGroupOp(
      plan.keys,
      plan.measures,
      fields,
      SimpleWideOpMeta(kind = WideOpKind.GroupByKey, numPartitions = n),
    )
    val shuffleId = StageBuilder.createShuffleStageUnified(
      ctx,
      Seq(sourceStageId),
      wideOp,
      builderMap,
      dependencies,
    )
    (shuffleId, Some(plan))

  def attachLimit(
      ctx: StageBuilder.BuildContext,
      plan: Plan.WideLimitOp,
      builderMap: mutable.Map[StageId, StageBuilder.StageDraft],
      dependencies: mutable.Map[StageId, mutable.Set[StageId]],
  ): (StageId, Option[Plan[_]]) =
    attachGather(
      ctx,
      plan.source,
      WideColumnLimitOp(
        plan.count,
        plan.skip,
        WideFields
          .known(plan.source)
          .getOrElse(Vector.empty[com.ewoodbury.scarlet.core.ColumnField]),
      ),
      plan,
      builderMap,
      dependencies,
    )

  private def attachGather(
      ctx: StageBuilder.BuildContext,
      source: Plan[com.ewoodbury.scarlet.core.WideRow],
      wideOp: WideOp,
      plan: Plan[_],
      builderMap: mutable.Map[StageId, StageBuilder.StageDraft],
      dependencies: mutable.Map[StageId, mutable.Set[StageId]],
  ): (StageId, Option[Plan[_]]) =
    val (sourceStageId, _) =
      StageBuilder.buildStagesFromPlan(ctx, source, builderMap, dependencies)
    val stageId = ctx.freshId()
    StageBuilder.putNewBuilder(
      builderMap,
      StageBuilder.StageDraft(
        id = stageId,
        ops = Vector.empty[Operation[Any, Any]],
        inputSources = Seq(StageBuilder.StageOutput(sourceStageId)),
        isShuffle = false,
        shuffleMeta = Some(wideOp),
        outputPartitioning = Some(PartitioningInfo.unknown(1)),
      ),
    )
    StageBuilder.addDependency(dependencies, stageId, sourceStageId)
    (stageId, Some(plan))

  /**
   * True when every operator under `plan` already has a StageBuilder arm. A sort or limit of a
   * join still uses [[WideOrderRows]] on the miss path until join is staged.
   */
  def stageable(plan: Plan[_]): Boolean =
    plan match
      case _: Plan.Source[_] => true
      case Plan.WideFilterOp(source, _, _) => stageable(source)
      case Plan.WideProjectOp(source, _) => stageable(source)
      case Plan.WideComputeOp(source, _, _) => stageable(source)
      case Plan.WideSortOp(source, _) => stageable(source)
      case Plan.WideLimitOp(source, _, _) => stageable(source)
      case Plan.WideGroupOp(source, _, _) => stageable(source)
      case _ => false
