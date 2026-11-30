package com.ewoodbury.scarlet.execution

import scala.collection.mutable

import com.ewoodbury.scarlet.core.{Plan, StageId, WideFields}

/**
 * Option B stages for wide sort, limit, group, and join. Sort and limit are gather stages. Group
 * and a hash join are hash-shuffle stages through the existing job-scoped
 * [[com.ewoodbury.scarlet.runtime.api.ShuffleService]]. A broadcast join is a gather-style stage:
 * the left child is read in place and the right child is gathered and broadcast once.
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

  def attachJoin(
      ctx: StageBuilder.BuildContext,
      plan: Plan.WideJoinOp,
      builderMap: mutable.Map[StageId, StageBuilder.StageDraft],
      dependencies: mutable.Map[StageId, mutable.Set[StageId]],
  ): (StageId, Option[Plan[_]]) =
    attachJoinOp(
      ctx,
      plan.left,
      plan.right,
      plan.leftKey,
      plan.rightKey,
      plan.broadcast,
      outer = false,
      plan,
      builderMap,
      dependencies,
    )

  def attachLeftJoin(
      ctx: StageBuilder.BuildContext,
      plan: Plan.WideLeftJoinOp,
      builderMap: mutable.Map[StageId, StageBuilder.StageDraft],
      dependencies: mutable.Map[StageId, mutable.Set[StageId]],
  ): (StageId, Option[Plan[_]]) =
    attachJoinOp(
      ctx,
      plan.left,
      plan.right,
      plan.leftKey,
      plan.rightKey,
      plan.broadcast,
      outer = true,
      plan,
      builderMap,
      dependencies,
    )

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

  private def attachJoinOp(
      ctx: StageBuilder.BuildContext,
      left: Plan[com.ewoodbury.scarlet.core.WideRow],
      right: Plan[com.ewoodbury.scarlet.core.WideRow],
      leftKey: Int,
      rightKey: Int,
      hint: Option[Boolean],
      outer: Boolean,
      plan: Plan[_],
      builderMap: mutable.Map[StageId, StageBuilder.StageDraft],
      dependencies: mutable.Map[StageId, mutable.Set[StageId]],
  ): (StageId, Option[Plan[_]]) =
    val (leftStageId, _) =
      StageBuilder.buildStagesFromPlan(ctx, left, builderMap, dependencies)
    val (rightStageId, _) =
      StageBuilder.buildStagesFromPlan(ctx, right, builderMap, dependencies)
    val n = ctx.query.conf.defaultShufflePartitions
    val useBroadcast = hint.getOrElse(
      ColumnarPlanner.lower(right, ctx.query).exists(JoinCost.preferBroadcast),
    )
    val kind = if outer then WideOpKind.LeftOuterJoin else WideOpKind.Join
    val strategy =
      if useBroadcast then Some(Plan.JoinStrategy.Broadcast)
      else Some(Plan.JoinStrategy.ShuffleHash)
    val wideOp = WideColumnJoinOp(
      leftKey,
      rightKey,
      WideFields.known(left).getOrElse(Vector.empty[com.ewoodbury.scarlet.core.ColumnField]),
      WideFields.known(right).getOrElse(Vector.empty[com.ewoodbury.scarlet.core.ColumnField]),
      outer,
      useBroadcast,
      SimpleWideOpMeta(
        kind = kind,
        numPartitions = n,
        joinStrategy = strategy,
        sides = Seq(StageBuilder.Side.Left, StageBuilder.Side.Right),
      ),
    )
    if useBroadcast then
      val stageId = ctx.freshId()
      StageBuilder.putNewBuilder(
        builderMap,
        StageBuilder.StageDraft(
          id = stageId,
          ops = Vector.empty[Operation[Any, Any]],
          inputSources = Seq(
            StageBuilder.StageOutput(leftStageId),
            StageBuilder.StageOutput(rightStageId),
          ),
          isShuffle = false,
          shuffleMeta = Some(wideOp),
          outputPartitioning = Some(PartitioningInfo.unknown(1)),
        ),
      )
      StageBuilder.addDependency(dependencies, stageId, leftStageId)
      StageBuilder.addDependency(dependencies, stageId, rightStageId)
      (stageId, Some(plan))
    else
      val shuffleId = StageBuilder.createShuffleStageUnified(
        ctx,
        Seq(leftStageId, rightStageId),
        wideOp,
        builderMap,
        dependencies,
      )
      (shuffleId, Some(plan))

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
   * True when every operator under `plan` already has a StageBuilder arm. A join whose output
   * names are not unique stays off the DAG so the miss path can keep the row schema, matching
   * main, instead of packing [[com.ewoodbury.scarlet.core.WideColumns]].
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
      case Plan.WideJoinOp(left, right, _, rightKey, _) =>
        stageable(left) && stageable(right) && uniqueJoinNames(left, right, rightKey)
      case Plan.WideLeftJoinOp(left, right, _, rightKey, _) =>
        stageable(left) && stageable(right) && uniqueJoinNames(left, right, rightKey)
      case _ => false

  private def uniqueJoinNames(
      left: Plan[com.ewoodbury.scarlet.core.WideRow],
      right: Plan[com.ewoodbury.scarlet.core.WideRow],
      rightKey: Int,
  ): Boolean =
    (WideFields.known(left), WideFields.known(right)) match
      case (Some(leftFields), Some(rightFields)) =>
        val names = leftFields.map(_.name) ++ rightFields.zipWithIndex.collect {
          case (field, ordinal) if ordinal != rightKey => field.name
        }
        names.size == names.distinct.size
      case _ => true
