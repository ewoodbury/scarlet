package com.ewoodbury.scarlet.execution

import scala.collection.mutable

import com.ewoodbury.scarlet.core.{Plan, StageId}

import StageBuilder.{BuildContext, ShuffleInput, Side, SourceInput, StageDraft, StageOutput}

/**
 * Shuffle-boundary helpers for [[StageBuilder]]. Split out so [[StageBuilder]] can stay under the
 * file-length cap while Option B attach methods land.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Any",
    "org.wartremover.warts.AsInstanceOf",
    "org.wartremover.warts.MutableDataStructures",
    "org.wartremover.warts.Equals",
    "org.wartremover.warts.RedundantAsInstanceOf",
  ),
)
private[execution] object StageBuilderParts:

  /**
   * Encapsulated mutation helpers to centralize stage builder and dependency management. Provides
   * single points for invariant checking and reduces accidental misuse.
   */
  private[execution] def putBuilder(
      builderMap: mutable.Map[StageId, StageDraft],
      builder: StageDraft,
  ): Unit = {
    builderMap(builder.id) = builder
  }

  private[execution] def putNewBuilder(
      builderMap: mutable.Map[StageId, StageDraft],
      builder: StageDraft,
  ): Unit = {
    // Check invariant: no duplicate stage IDs
    require(
      !builderMap.contains(builder.id),
      s"Stage ID ${builder.id} already exists in builder map",
    )
    builderMap(builder.id) = builder
  }

  private[execution] def addDependency(
      dependencies: mutable.Map[StageId, mutable.Set[StageId]],
      child: StageId,
      parent: StageId,
  ): Unit = {
    require(child != parent, s"Stage $child cannot depend on itself")
    dependencies.getOrElseUpdate(child, mutable.Set.empty) += parent
  }

  /**
   * Appends a narrow operation to an existing stage or creates a new stage if needed. This handles
   * the logic of when operations can be chained vs when new stages are required. Returns the
   * StageId that will produce the result (could be the source stage or a new one).
   */
  private[execution] def appendOperation(
      ctx: BuildContext,
      sourceStageId: StageId,
      op: Operation[Any, Any],
      builderMap: mutable.Map[StageId, StageDraft],
      dependencies: mutable.Map[StageId, mutable.Set[StageId]],
  ): StageId = {
    val sourceBuilder = builderMap(sourceStageId)

    if (sourceBuilder.isShuffle || isGather(sourceBuilder.shuffleMeta)) {
      // Can't extend a shuffle or Option B gather stage, create a new narrow stage
      val newStageId = ctx.freshId()
      val newBuilder = StageDraft(
        id = newStageId,
        ops = Vector(op),
        inputSources = Seq(StageOutput(sourceStageId)),
        isShuffle = false,
        shuffleMeta = None,
        outputPartitioning = updatePartitioning(sourceBuilder.outputPartitioning, op),
      )
      putNewBuilder(builderMap, newBuilder)

      // Add dependency: new stage depends on source stage
      addDependency(dependencies, newStageId, sourceStageId)
      newStageId
    } else {
      // Narrow ops can chain onto any non-shuffle stage: ops run per partition of the stage's
      // output, which is valid for single-input stages and for concatenation stages (union).
      val canChain = sourceBuilder.inputSources.forall {
        case _: SourceInput => true
        case _: StageOutput => true
        case _: ShuffleInput => false
      }

      if (canChain) {
        // Extend the existing stage by appending the operation
        val updatedOps = sourceBuilder.ops :+ op
        val updatedBuilder = sourceBuilder.copy(
          ops = updatedOps,
          outputPartitioning = updatePartitioning(sourceBuilder.outputPartitioning, op),
        )
        putBuilder(builderMap, updatedBuilder)
        sourceStageId
      } else {
        // Create a new stage that reads the source stage's computed output
        val newStageId = ctx.freshId()
        val newBuilder = StageDraft(
          id = newStageId,
          ops = Vector(op),
          inputSources = Seq(StageOutput(sourceStageId)),
          isShuffle = false,
          shuffleMeta = None,
          outputPartitioning = updatePartitioning(sourceBuilder.outputPartitioning, op),
        )
        putNewBuilder(builderMap, newBuilder)
        addDependency(dependencies, newStageId, sourceStageId)
        newStageId
      }
    }
  }

  /**
   * Builds a side-tagged shuffle stage for an outer join. The strategy hint is recorded and the
   * row executor does not read it.
   */
  private[execution] def buildOuterJoinStage(
      ctx: BuildContext,
      left: Plan[_],
      right: Plan[_],
      joinStrategy: Option[Plan.JoinStrategy],
      kind: WideOpKind,
      wideOp: SimpleWideOpMeta => WideOp,
      plan: Plan[_],
      builderMap: mutable.Map[StageId, StageDraft],
      dependencies: mutable.Map[StageId, mutable.Set[StageId]],
  ): (StageId, Option[Plan[_]]) = {
    val (leftStageId, _) = StageBuilder.buildStagesFromPlan(ctx, left, builderMap, dependencies)
    val (rightStageId, _) = StageBuilder.buildStagesFromPlan(ctx, right, builderMap, dependencies)
    val numPartitions = ctx.query.conf.defaultShufflePartitions
    val shuffleId = createShuffleStageUnified(
      ctx,
      Seq(leftStageId, rightStageId),
      wideOp(
        SimpleWideOpMeta(
          kind = kind,
          numPartitions = numPartitions,
          // Recorded for the plan. The row executor does not read it.
          joinStrategy = joinStrategy,
          sides = Seq(Side.Left, Side.Right),
        ),
      ),
      builderMap,
      dependencies,
    )
    (shuffleId, Some(plan))
  }

  /**
   * Creates a shuffle stage using the unified builder approach.
   */
  @SuppressWarnings(Array("org.wartremover.warts.SeqApply", "org.wartremover.warts.IterableOps"))
  private[execution] def createShuffleStageUnified(
      ctx: BuildContext,
      upstreamIds: Seq[StageId],
      wideOp: WideOp,
      builderMap: mutable.Map[StageId, StageDraft],
      dependencies: mutable.Map[StageId, mutable.Set[StageId]],
  ): StageId = {
    val shuffleStageId = ctx.freshId()

    // Get metadata from the WideOp
    val meta = wideOp match {
      case GroupByKeyWideOp(m) => m
      case WideColumnGroupOp(_, _, _, m) => m
      case WideColumnJoinOp(_, _, _, _, _, _, m) => m
      case CountByKeyWideOp(m) => m
      case CountSumByKeyWideOp(m) => m
      case ExtremumByKeyWideOp(m, _) => m
      case CountSumByLongKeyWideOp(m) => m
      case CountSumByStringKeyWideOp(m) => m
      case CountSumByIntLongKeyWideOp(m) => m
      case ReduceByKeyWideOp(m) => m
      case SortByWideOp(m) => m
      case PartitionByWideOp(m) => m
      case RepartitionWideOp(m) => m
      case CoalesceWideOp(m) => m
      case DistinctWideOp(m) => m
      case JoinWideOp(m) => m
      case LeftOuterJoinWideOp(m) => m
      case RightOuterJoinWideOp(m) => m
      case FullOuterJoinWideOp(m) => m
      case CoGroupWideOp(m) => m
      case _: WideColumnSortOp | _: WideColumnLimitOp =>
        throw new IllegalStateException(
          "wide column sort and limit are gather stages, not shuffle writes",
        )
    }

    // Create shuffle input sources based on operation type
    val shuffleInputSources = meta.kind match {
      case WideOpKind.Join | WideOpKind.LeftOuterJoin | WideOpKind.RightOuterJoin |
          WideOpKind.FullOuterJoin | WideOpKind.CoGroup =>
        // Multi-input operations need sides
        require(upstreamIds.length == 2, s"${meta.kind} requires exactly 2 upstream stages")
        require(meta.sides.length == 2, s"${meta.kind} requires exactly 2 sides")
        Seq(
          ShuffleInput(upstreamIds(0), Some(meta.sides(0)), meta.numPartitions),
          ShuffleInput(upstreamIds(1), Some(meta.sides(1)), meta.numPartitions),
        )
      case _ =>
        // Single-input operations
        require(upstreamIds.length == 1, s"${meta.kind} requires exactly 1 upstream stage")
        upstreamIds.headOption match {
          case Some(upstreamId) => Seq(ShuffleInput(upstreamId, None, meta.numPartitions))
          case None =>
            throw new IllegalStateException(
              s"${meta.kind} operation missing required upstream stage",
            )
        }
    }

    // Keyed shuffles are hash. sortBy is range-ordered.
    // repartition and coalesce only promise a width: the writer hashes the element.
    val outputPartitioning = meta.kind match {
      case WideOpKind.GroupByKey | WideOpKind.ReduceByKey | WideOpKind.PartitionBy |
          WideOpKind.Join | WideOpKind.LeftOuterJoin | WideOpKind.RightOuterJoin |
          WideOpKind.FullOuterJoin | WideOpKind.CoGroup =>
        Some(PartitioningInfo.hash(meta.numPartitions))
      case WideOpKind.SortBy =>
        Some(PartitioningInfo.rangeSorted(meta.numPartitions))
      case WideOpKind.Repartition | WideOpKind.Distinct =>
        // The writer hashes the element. That is not pair-key hash and not round-robin.
        Some(PartitioningInfo.unknown(meta.numPartitions))
      case WideOpKind.Coalesce =>
        Some(PartitioningInfo.unknown(meta.numPartitions))
    }

    putNewBuilder(
      builderMap,
      StageDraft(
        id = shuffleStageId,
        ops = Vector.empty[Operation[Any, Any]], // Shuffle stages don't have narrow operations
        inputSources = shuffleInputSources,
        isShuffle = true,
        shuffleMeta = Some(wideOp),
        outputPartitioning = outputPartitioning,
      ),
    )

    // Add dependencies for all upstream stages
    upstreamIds.foreach { upstreamId =>
      addDependency(dependencies, shuffleStageId, upstreamId)
    }

    shuffleStageId
  }

  // --- Metadata helpers ---

  /**
   * How a narrow operation changes partitioning metadata.
   *
   * Filter and the pair-key ops keep range and ordering: they do not replace the element or
   * reorder the partition. `map`, `flatMap`, and `mapPartitions` drop both and keep hash.
   * `mapIntKey` drops hash as well, because the key changed. `keys` and `values` drop hash because
   * the output is no longer a pair. A bypassed `repartition` is an identity, so it keeps the
   * upstream description. True shuffle stages set theirs in `createShuffleStageUnified`. A new
   * [[Operation]] subtype has to be handled here.
   */
  // The operation arrives across a type-erased cast (see [[StageFromOp]]), so the pair-typed arms
  // are live even though no `Operation[Any, Any]` can statically inhabit them.
  private[execution] def updatePartitioning(
      prev: Option[PartitioningInfo],
      op: Operation[?, ?],
  ): Option[PartitioningInfo] = {
    val result = op match {
      case _: KeysOp[_, _] | _: ValuesOp[_, _] | _: MapIntKeyOp =>
        prev.map(_.withoutPairDistribution)

      case _: MapOp[_, _] | _: FlatMapOp[_, _] | _: MapPartitionsOp[_, _] =>
        prev.map(_.withoutRangeOrOrdering)

      case pbl: PartitionByLocalOp[_, _] =>
        Some(PartitioningInfo.hash(pbl.numPartitions))

      case rep: RepartitionOp[_] =>
        prev match {
          case Some(info) if info.numPartitions == rep.numPartitions => Some(info)
          case _ => Some(PartitioningInfo.unknown(rep.numPartitions))
        }

      case coal: CoalesceOp[_] =>
        Some(PartitioningInfo.unknown(coal.numPartitions))

      case _: FilterOp[_] | _: MapValuesOp[_, _, _] | _: FilterKeysOp[_, _] |
          _: FilterValuesOp[_, _] | _: FlatMapValuesOp[_, _, _] | _: DistinctOp[_] |
          _: GroupByKeyLocalOp[_, _] | _: CountByKeyLocalOp[_, _] | _: CountSumByKeyLocalOp |
          _: CountSumByLongKeyLocalOp | _: CountSumByStringKeyLocalOp |
          _: CountSumByIntLongKeyLocalOp | _: ReduceByKeyLocalOp[_, _] | _: ExtremumByKeyLocalOp |
          _: WideFilterOp | _: WideProjectOp | _: WideComputeOp =>
        prev
    }

    result.foreach { partitioning =>
      require(
        partitioning.numPartitions > 0,
        s"Invalid partitioning from operation $op: numPartitions must be > 0, got ${partitioning.numPartitions}",
      )
      partitioning.invalidReason.foreach { reason =>
        throw new IllegalArgumentException(
          s"Invalid partitioning from operation $op: $reason",
        )
      }
    }

    result
  }

  /** Wide column sort and limit gather in one partition; narrow ops must start a new stage. */
  private def isGather(wideOp: Option[WideOp]): Boolean =
    wideOp.exists {
      case _: WideColumnSortOp | _: WideColumnLimitOp => true
      case join: WideColumnJoinOp => join.broadcast
      case _ => false
    }
