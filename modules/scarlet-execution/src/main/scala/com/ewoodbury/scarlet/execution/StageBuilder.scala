package com.ewoodbury.scarlet.execution

import scala.collection.mutable

import com.ewoodbury.scarlet.core.{Partition, Plan, StageId}

/**
 * Builds stage execution graphs from plans, handling both narrow transformations and shuffle
 * boundaries for wide transformations. Finished graphs are checked by [[StageGraphValidation]].
 *
 * Named erasure boundary: plan element types are erased when operations are accumulated into
 * stages, and materialization casts back to the closure types the executor runs. Safe because Plan
 * and Operation carry the same types for any given pipeline position.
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
object StageBuilder:

  /**
   * Information about a stage in the execution graph.
   *
   * `outputPartitioning` is set by shuffle stages and preserved or updated by narrow ops. It is
   * not inferred from record order. See [[PartitioningInfo]].
   */
  case class StageInfo(
      id: StageId,
      stage: Stage[_, _],
      inputSources: Seq[InputSource], // What this stage reads from
      isShuffleStage: Boolean,
      /** For shuffle stages, the wide operation this stage executes. */
      wideOp: Option[WideOp],
      outputPartitioning: Option[PartitioningInfo],
      /** Narrow ops accumulated on this stage. Empty for a shuffle or gather stage. */
      ops: Vector[Operation[?, ?]] = Vector.empty,
  )

  /**
   * Represents where a stage gets its input data from.
   */
  sealed trait InputSource
  case class SourceInput(partitions: Seq[Partition[_]]) extends InputSource

  /**
   * Side tag to disambiguate multi-input wide operations (e.g., join/cogroup).
   */
  enum Side:
    case Left, Right

  /**
   * Unified shuffle input that can handle both single-input and multi-input shuffle operations.
   * The optional side parameter disambiguates multi-input operations (e.g., join/cogroup).
   */
  case class ShuffleInput(stageId: StageId, side: Option[Side], numPartitions: Int)
      extends InputSource

  /**
   * References the runtime output of a previously computed stage. Used for operations like union
   * that need to concatenate upstream results without reshuffling.
   */
  case class StageOutput(stageId: StageId) extends InputSource

  /**
   * Complete stage execution graph with dependencies.
   */
  case class StageGraph(
      stages: Map[StageId, StageInfo],
      dependencies: Map[StageId, Set[StageId]], // stage ID -> dependent stage IDs
      finalStageId: StageId,
  )

  /**
   * Immutable stage draft for accumulating operations during stage construction. All fields are
   * immutable; mutations create new instances.
   */
  private[execution] case class StageDraft(
      id: StageId,
      ops: Vector[Operation[Any, Any]],
      inputSources: Seq[InputSource],
      isShuffle: Boolean,
      /** Set exactly when `isShuffle` is true: the wide operation this stage executes. */
      shuffleMeta: Option[WideOp],
      outputPartitioning: Option[PartitioningInfo],
  )

  // Per-build context to generate monotonically increasing stage IDs without global/shared state
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private[execution] final case class BuildContext(var nextId: Int, query: QueryContext):
    def freshId(): StageId =
      val id = StageId(nextId)
      nextId = nextId + 1
      id

  /**
   * Encapsulated mutation helpers. Implemented in [[StageBuilderParts]].
   */
  private[execution] def putBuilder(
      builderMap: mutable.Map[StageId, StageDraft],
      builder: StageDraft,
  ): Unit =
    StageBuilderParts.putBuilder(builderMap, builder)

  private[execution] def putNewBuilder(
      builderMap: mutable.Map[StageId, StageDraft],
      builder: StageDraft,
  ): Unit =
    StageBuilderParts.putNewBuilder(builderMap, builder)

  private[execution] def addDependency(
      dependencies: mutable.Map[StageId, mutable.Set[StageId]],
      child: StageId,
      parent: StageId,
  ): Unit =
    StageBuilderParts.addDependency(dependencies, child, parent)

  /**
   * Builds a complete stage graph from a plan using the unified builder approach. This replaces
   * the old recursive approach with a more structured operation accumulation.
   */
  def buildStageGraph[A](plan: Plan[A]): StageGraph =
    buildStageGraph(plan, QueryContext.compatibility)

  def buildStageGraph[A](plan: Plan[A], query: QueryContext): StageGraph = {
    val ctx = BuildContext(0, query)
    val builderMap = mutable.Map[StageId, StageDraft]()
    val dependencies = mutable.Map[StageId, mutable.Set[StageId]]()

    val (finalStageId, _) = buildStagesFromPlan(ctx, plan, builderMap, dependencies)

    // Convert StageDraft instances to StageInfo instances
    val stageMap = mutable.Map[StageId, StageInfo]()
    builderMap.foreachEntry { (stageId, builder) =>
      val stage = if (builder.isShuffle) {
        // For shuffle stages, create placeholder stage (will be replaced by actual shuffle logic)
        Stage.SingleOpStage[Any, Any](identity)
      } else {
        // For narrow stages, materialize the operation vector into a concrete stage
        // If there are no operations (e.g., source stages), create an identity stage
        if (builder.ops.isEmpty) {
          Stage.SingleOpStage[Any, Any](identity)
        } else {
          materialize(builder.ops)
        }
      }

      stageMap(stageId) = StageInfo(
        id = stageId,
        stage = stage,
        inputSources = builder.inputSources,
        isShuffleStage = builder.isShuffle,
        wideOp = builder.shuffleMeta,
        outputPartitioning = builder.outputPartitioning,
        ops = builder.ops,
      )
    }

    val stageGraph = StageGraph(
      stageMap.toMap,
      dependencies.map { case (k, v) => k -> v.toSet }.toMap,
      finalStageId,
    )

    // Post-build validation
    validateStageGraph(stageGraph)

    stageGraph
  }

  /**
   * Validates StageGraph invariants to catch errors early. Checks for consistency issues that
   * could cause runtime failures.
   */
  private[execution] def validateStageGraph(graph: StageGraph): Unit =
    StageGraphValidation.validate(graph)

  /**
   * Materializes a vector of operations into a concrete Stage form.
   *
   * This function converts a sequence of Operation ADT instances into executable Stage objects. It
   * employs several optimization strategies:
   *
   *   1. **Single Operation Optimization**: For single operations, returns the operation directly
   *      without unnecessary chaining to minimize overhead.
   *   2. **Efficient Chaining**: For multiple operations, uses a left fold to build the chain,
   *      creating ChainedStage instances that compose operations efficiently.
   *
   * @param ops
   *   Non-empty vector of operations to materialize
   * @return
   *   A concrete Stage that can be executed
   * @note
   *   This function only handles narrow operations, and the match in `StageFromOp` is exhaustive,
   *   so an unhandled [[Operation]] subtype is a compile error. Wide operations should be
   *   processed through separate shuffle stages before materialization.
   */
  // Vector is immutable, and require(ops.nonEmpty) already ran, so head and tail are total.
  @SuppressWarnings(Array("org.wartremover.warts.IterableOps"))
  private[execution] def materialize(ops: Vector[Operation[Any, Any]]): Stage[Any, Any] = {
    require(ops.nonEmpty, "Cannot materialize empty operation vector")

    // For single operations, return the operation directly without chaining
    if (ops.length == 1) {
      createStageFromOp(ops.head)
    } else {
      // For multiple operations, build the chain efficiently
      val firstOp = ops.head
      ops.tail.foldLeft(createStageFromOp(firstOp)) { (stage, op) =>
        chainOperationUnsafe(stage, op)
      }
    }
  }

  /**
   * Helper function to chain an operation onto an existing stage. This function encapsulates the
   * pattern matching for operation chaining and eliminates the need for unsafe type casting where
   * possible.
   */
  private def chainOperationUnsafe(
      stage: Stage[Any, Any],
      op: Operation[Any, Any],
  ): Stage[Any, Any] = {
    Stage.ChainedStage(stage, StageFromOp(op))
  }

  /**
   * Creates a concrete Stage object from a single Operation ADT instance.
   *
   * This method serves as the bridge between the high-level Operation ADT and the concrete Stage
   * implementations that can be executed by the runtime. It pattern matches on the operation type
   * and delegates to the appropriate Stage constructor.
   *
   * The method handles all narrow transformation operations including:
   *   - Basic transformations: MapOp, FilterOp, FlatMapOp, DistinctOp
   *   - Key-value operations: KeysOp, ValuesOp, MapValuesOp, FilterKeysOp, FilterValuesOp,
   *     FlatMapValuesOp
   *   - Partition operations: MapPartitionsOp
   *   - Local/bypass operations: GroupByKeyLocalOp, CountByKeyLocalOp, ReduceByKeyLocalOp,
   *     PartitionByLocalOp
   *
   * This method is optimized for creating individual stages and is more efficient than
   * materialize() when dealing with single operations, as it avoids unnecessary ChainedStage
   * wrapping.
   *
   * @param op
   *   The Operation to convert into a Stage
   * @return
   *   A concrete Stage[Any, Any] that can be executed
   * @note
   *   This method only supports narrow operations, and the match in `StageFromOp` is exhaustive,
   *   so an unhandled [[Operation]] subtype is a compile error. Wide operations should be handled
   *   through shuffle stages created by createShuffleStageUnified().
   */
  private def createStageFromOp(op: Operation[Any, Any]): Stage[Any, Any] =
    StageFromOp(op)

  /**
   * Materializes a wide subtree on [[ColumnStage.partitions]] and attaches the partitions as a
   * source. A plan that cannot lower is refused; this does not rebuild an Option B stage DAG.
   */
  private def attachWide[A](
      ctx: BuildContext,
      plan: Plan[A],
      builderMap: mutable.Map[StageId, StageDraft],
  ): (StageId, Option[Plan[_]]) =
    val parts =
      WideMissKernels.partitions(plan, ctx.query).getOrElse(WideMissKernels.refuse(plan))
    val stageId = ctx.freshId()
    putNewBuilder(
      builderMap,
      StageDraft(
        id = stageId,
        ops = Vector.empty[Operation[Any, Any]],
        inputSources = Seq(SourceInput(parts)),
        isShuffle = false,
        shuffleMeta = None,
        outputPartitioning = Some(PartitioningInfo.unknown(parts.size)),
      ),
    )
    (stageId, Some(plan))

  /**
   * Core recursive method that traverses a Plan tree and builds stage graphs with operation
   * accumulation.
   *
   * This method implements the unified stage building algorithm that processes Plan nodes
   * recursively, accumulating narrow operations into stages and creating shuffle boundaries for
   * wide operations.
   *
   * The method handles three main categories of Plan nodes:
   *
   *   1. **Data Sources (Plan.Source)**:
   *      - Base case that creates initial stage builders for data partitions
   *      - Sets up source partitioning metadata based on partition count
   *      - Returns the stage ID and original Plan for dependency tracking
   *   2. **Narrow Transformations**:
   *      - Accumulates operations using appendOperation() when possible
   *      - Creates new stages when chaining is not feasible
   *      - Handles: MapOp, FilterOp, FlatMapOp, KeysOp, ValuesOp, MapValuesOp, FilterKeysOp,
   *        FilterValuesOp, FlatMapValuesOp, MapPartitionsOp
   *   3. **Multi-input Operations**:
   *      - UnionOp: Creates a new stage that reads from both input stages
   *      - Preserves no partitioning metadata due to input consolidation
   *   4. **Wide Transformations (Shuffle Operations)**:
   *      - GroupByKeyOp, CountByKeyOp, ReduceByKeyOp: Supports shuffle bypass optimization when
   *        already partitioned correctly
   *      - SortByOp, SortByIntKeyOp, SortByIntValueDescOp, SortByLongKeyOp, SortByStringKeyOp,
   *        SortByLongValueDescOp, SortByStringValueDescOp, PartitionByOp, RepartitionOp,
   *        CoalesceOp, DistinctOp: Always creates shuffle boundaries
   *      - JoinOp, LeftOuterJoinOp, RightOuterJoinOp, FullOuterJoinOp, CoGroupOp: Multi-input wide
   *        operations with side tagging for disambiguation
   *      - Uses WideOp metadata structures for shuffle execution planning
   *
   * **Optimization Strategies**:
   *   - Shuffle Bypass: For operations like groupByKey/countByKey/reduceByKey, checks if upstream
   *     partitioning matches requirements and bypasses shuffle when possible
   *   - Operation Chaining: Accumulates multiple narrow operations into single stages to reduce
   *     overhead
   *   - Dependency Tracking: Builds comprehensive dependency graph for execution ordering
   *
   * @param ctx
   *   BuildContext for generating unique stage IDs
   * @param plan
   *   The Plan node to process recursively
   * @param builderMap
   *   Mutable map accumulating stage builders (modified in place)
   * @param dependencies
   *   Mutable map tracking stage dependencies (modified in place)
   * @tparam A
   *   Type parameter of the Plan (preserved for type safety)
   * @return
   *   Tuple of (StageId, Option[Plan]) where StageId is the resulting stage identifier, and
   *   Option[Plan] contains the original Plan for shuffle operation metadata
   * @note
   *   This method modifies builderMap and dependencies in place for efficiency
   * @note
   *   The return Plan is crucial for shuffle stages to preserve original operation metadata
   */
  private[execution] def buildStagesFromPlan[A](
      ctx: BuildContext,
      plan: Plan[A],
      builderMap: mutable.Map[StageId, StageDraft],
      dependencies: mutable.Map[StageId, mutable.Set[StageId]],
  ): (StageId, Option[Plan[_]]) = {
    plan match {
      // Base case: data source - don't create a stage yet, let operations chain to it
      case source: Plan.Source[_] =>
        val stageId = ctx.freshId()
        putNewBuilder(
          builderMap,
          StageDraft(
            id = stageId,
            ops = Vector.empty[
              Operation[Any, Any],
            ], // No operations for source - operations will be chained here
            inputSources = Seq(SourceInput(source.partitions)),
            isShuffle = false,
            shuffleMeta = None,
            outputPartitioning = Some(PartitioningInfo.unknown(source.partitions.size)),
          ),
        )
        (stageId, Some(source))

      // Narrow transformations - accumulate operations or create new stages
      case Plan.MapOp(sourcePlan, f) =>
        val (sourceStageId, _) = buildStagesFromPlan(ctx, sourcePlan, builderMap, dependencies)
        val resultId = appendOperation(
          ctx,
          sourceStageId,
          Operation.fromPlan(plan),
          builderMap,
          dependencies,
        )
        (resultId, Some(plan))

      case Plan.FilterOp(sourcePlan, p) =>
        val (sourceStageId, _) = buildStagesFromPlan(ctx, sourcePlan, builderMap, dependencies)
        val resultId = appendOperation(
          ctx,
          sourceStageId,
          Operation.fromPlan(plan),
          builderMap,
          dependencies,
        )
        (resultId, Some(plan))

      case wide: Plan.WideFilterOp => attachWide(ctx, wide, builderMap)
      case wide: Plan.WideProjectOp => attachWide(ctx, wide, builderMap)
      case wide: Plan.WideComputeOp => attachWide(ctx, wide, builderMap)
      case wide: Plan.WideJoinOp => attachWide(ctx, wide, builderMap)
      case wide: Plan.WideLeftJoinOp => attachWide(ctx, wide, builderMap)
      case wide: Plan.WideGroupOp => attachWide(ctx, wide, builderMap)
      case wide: Plan.WideSortOp => attachWide(ctx, wide, builderMap)
      case wide: Plan.WideLimitOp => attachWide(ctx, wide, builderMap)

      case Plan.FlatMapOp(sourcePlan, f) =>
        val (sourceStageId, _) = buildStagesFromPlan(ctx, sourcePlan, builderMap, dependencies)
        val resultId = appendOperation(
          ctx,
          sourceStageId,
          Operation.fromPlan(plan),
          builderMap,
          dependencies,
        )
        (resultId, Some(plan))

      case distinct: Plan.DistinctOp[_] =>
        DistinctStages.attach(ctx, distinct, builderMap, dependencies)

      case Plan.KeysOp(sourcePlan) =>
        val (sourceStageId, _) = buildStagesFromPlan(ctx, sourcePlan, builderMap, dependencies)
        val resultId = appendOperation(
          ctx,
          sourceStageId,
          Operation.fromPlan(plan),
          builderMap,
          dependencies,
        )
        (resultId, Some(plan))

      case Plan.ValuesOp(sourcePlan) =>
        val (sourceStageId, _) = buildStagesFromPlan(ctx, sourcePlan, builderMap, dependencies)
        val resultId = appendOperation(
          ctx,
          sourceStageId,
          Operation.fromPlan(plan),
          builderMap,
          dependencies,
        )
        (resultId, Some(plan))

      case Plan.MapValuesOp(sourcePlan, f) =>
        val (sourceStageId, _) = buildStagesFromPlan(ctx, sourcePlan, builderMap, dependencies)
        val resultId = appendOperation(
          ctx,
          sourceStageId,
          Operation.fromPlan(plan),
          builderMap,
          dependencies,
        )
        (resultId, Some(plan))

      case Plan.MapIntKeyOp(sourcePlan, _) =>
        val (sourceStageId, _) = buildStagesFromPlan(ctx, sourcePlan, builderMap, dependencies)
        val resultId = appendOperation(
          ctx,
          sourceStageId,
          Operation.fromPlan(plan),
          builderMap,
          dependencies,
        )
        (resultId, Some(plan))

      case Plan.FilterKeysOp(sourcePlan, p) =>
        val (sourceStageId, _) = buildStagesFromPlan(ctx, sourcePlan, builderMap, dependencies)
        val resultId = appendOperation(
          ctx,
          sourceStageId,
          Operation.fromPlan(plan),
          builderMap,
          dependencies,
        )
        (resultId, Some(plan))

      case Plan.FilterValuesOp(sourcePlan, p) =>
        val (sourceStageId, _) = buildStagesFromPlan(ctx, sourcePlan, builderMap, dependencies)
        val resultId = appendOperation(
          ctx,
          sourceStageId,
          Operation.fromPlan(plan),
          builderMap,
          dependencies,
        )
        (resultId, Some(plan))

      case Plan.FlatMapValuesOp(sourcePlan, f) =>
        val (sourceStageId, _) = buildStagesFromPlan(ctx, sourcePlan, builderMap, dependencies)
        val resultId = appendOperation(
          ctx,
          sourceStageId,
          Operation.fromPlan(plan),
          builderMap,
          dependencies,
        )
        (resultId, Some(plan))

      case Plan.MapPartitionsOp(sourcePlan, f) =>
        val (sourceStageId, _) = buildStagesFromPlan(ctx, sourcePlan, builderMap, dependencies)
        val resultId = appendOperation(
          ctx,
          sourceStageId,
          Operation.fromPlan(plan),
          builderMap,
          dependencies,
        )
        (resultId, Some(plan))

      case Plan.UnionOp(left, right) =>
        val (leftStageId, _) = buildStagesFromPlan(ctx, left, builderMap, dependencies)
        val (rightStageId, _) = buildStagesFromPlan(ctx, right, builderMap, dependencies)

        // Union creates a new narrow stage that reads outputs from both input stages
        val unionStageId = ctx.freshId()
        putNewBuilder(
          builderMap,
          StageDraft(
            id = unionStageId,
            ops = Vector.empty[Operation[Any, Any]], // No operations, just union of inputs
            inputSources = Seq(StageOutput(leftStageId), StageOutput(rightStageId)),
            isShuffle = false,
            shuffleMeta = None,
            outputPartitioning = None, // Union doesn't preserve partitioning
          ),
        )

        addDependency(dependencies, unionStageId, leftStageId)
        addDependency(dependencies, unionStageId, rightStageId)
        (unionStageId, Some(plan))

      case _: Plan.IntersectOp[_] | _: Plan.ExceptOp[_] | _: Plan.WindowOp[_] =>
        throw new IllegalStateException("set and window ops run through DefaultExecutionService")

      // Wide transformations (create shuffle boundaries)
      case groupByKey: Plan.GroupByKeyOp[_, _] =>
        val (sourceStageId, _) =
          buildStagesFromPlan(ctx, groupByKey.source, builderMap, dependencies)
        val src = builderMap(sourceStageId)
        val defaultN = ctx.query.conf.defaultShufflePartitions

        if (Operation.canBypassShuffle(groupByKey, src.outputPartitioning, ctx.query.conf)) {
          // Add local groupByKey operation to existing stage since shuffle can be bypassed
          val resultId = appendOperation(
            ctx,
            sourceStageId,
            GroupByKeyLocalOp[Any, Any]().asInstanceOf[Operation[Any, Any]],
            builderMap,
            dependencies,
          )
          (resultId, Some(groupByKey))
        } else {
          val shuffleId = createShuffleStageUnified(
            ctx,
            Seq(sourceStageId),
            GroupByKeyWideOp(
              SimpleWideOpMeta(
                kind = WideOpKind.GroupByKey,
                numPartitions = defaultN,
              ),
            ),
            builderMap,
            dependencies,
          )
          (shuffleId, Some(groupByKey))
        }

      case countByKey: Plan.CountByKeyOp[_, _] =>
        val (sourceStageId, _) =
          buildStagesFromPlan(ctx, countByKey.source, builderMap, dependencies)
        val src = builderMap(sourceStageId)
        val defaultN = ctx.query.conf.defaultShufflePartitions

        if (Operation.canBypassShuffle(countByKey, src.outputPartitioning, ctx.query.conf)) {
          // Add the local count to the existing stage. The upstream hash is already the group key.
          val resultId = appendOperation(
            ctx,
            sourceStageId,
            CountByKeyLocalOp[Any, Any]().asInstanceOf[Operation[Any, Any]],
            builderMap,
            dependencies,
          )
          (resultId, Some(countByKey))
        } else {
          // No separate wide-op kind. GroupByKey metadata is the key hash, and the stage runs a
          // count rather than GroupByKeyWideOp, which returns (K, Iterable[V]).
          val shuffleId = createShuffleStageUnified(
            ctx,
            Seq(sourceStageId),
            CountByKeyWideOp(
              SimpleWideOpMeta(
                kind = WideOpKind.GroupByKey,
                numPartitions = defaultN,
              ),
            ),
            builderMap,
            dependencies,
          )
          (shuffleId, Some(countByKey))
        }

      case countSum: Plan.CountSumByKeyOp =>
        CountSumStages.attach(ctx, countSum, builderMap, dependencies)

      case extremum: Plan.ExtremumByKeyOp =>
        ExtremumStages.attach(ctx, extremum, builderMap, dependencies)

      case longSum: Plan.CountSumByLongKeyOp =>
        CountSumStages.attachLong(ctx, longSum, builderMap, dependencies)

      case stringSum: Plan.CountSumByStringKeyOp =>
        CountSumStages.attachString(ctx, stringSum, builderMap, dependencies)

      case intLongSum: Plan.CountSumByIntLongKeyOp =>
        CountSumStages.attachIntLong(ctx, intLongSum, builderMap, dependencies)

      case reduceByKey: Plan.ReduceByKeyOp[_, _] =>
        val (sourceStageId, _) =
          buildStagesFromPlan(ctx, reduceByKey.source, builderMap, dependencies)
        val src = builderMap(sourceStageId)
        val defaultN = ctx.query.conf.defaultShufflePartitions

        if (Operation.canBypassShuffle(reduceByKey, src.outputPartitioning, ctx.query.conf)) {
          // Add local reduceByKey operation to existing stage since shuffle can be bypassed
          val resultId = appendOperation(
            ctx,
            sourceStageId,
            ReduceByKeyLocalOp[Any, Any](reduceByKey.reduceFunc.asInstanceOf[(Any, Any) => Any])
              .asInstanceOf[Operation[Any, Any]],
            builderMap,
            dependencies,
          )
          (resultId, Some(reduceByKey))
        } else {
          val shuffleId = createShuffleStageUnified(
            ctx,
            Seq(sourceStageId),
            ReduceByKeyWideOp(
              ReduceWideOpMeta(
                numPartitions = defaultN,
                reduceFunc = reduceByKey.reduceFunc,
              ),
            ),
            builderMap,
            dependencies,
          )
          (shuffleId, Some(reduceByKey))
        }

      case sortBy: Plan.SortByOp[_, _] =>
        SortStages.shuffle(
          ctx,
          sortBy.source,
          sortBy.keyFunc,
          sortBy.ordering,
          sortBy,
          builderMap,
          dependencies,
        )

      case intSort: Plan.SortByIntKeyOp =>
        SortStages.shuffle(
          ctx,
          intSort.source,
          (pair: (Int, Int)) => pair._1,
          Ordering.Int,
          intSort,
          builderMap,
          dependencies,
        )

      case valueSort: Plan.SortByIntValueDescOp =>
        SortStages.shuffle(
          ctx,
          valueSort.source,
          (pair: (Int, Int)) => (pair._2, pair._1),
          Ordering.Tuple2(Ordering.Int.reverse, Ordering.Int),
          valueSort,
          builderMap,
          dependencies,
        )

      case longSort: Plan.SortByLongKeyOp =>
        SortStages.shuffle(
          ctx,
          longSort.source,
          (pair: (Long, Long)) => pair._1,
          Ordering.Long,
          longSort,
          builderMap,
          dependencies,
        )

      case stringSort: Plan.SortByStringKeyOp =>
        SortStages.shuffle(
          ctx,
          stringSort.source,
          (pair: (String, Int)) => SortStages.stringKey(pair),
          Ordering.String,
          stringSort,
          builderMap,
          dependencies,
        )

      case longValue: Plan.SortByLongValueDescOp =>
        SortStages.shuffle(
          ctx,
          longValue.source,
          SortStages.longValueKey,
          Ordering.Tuple2(Ordering.Long.reverse, Ordering.Long),
          longValue,
          builderMap,
          dependencies,
        )

      case stringValue: Plan.SortByStringValueDescOp =>
        SortStages.shuffle(
          ctx,
          stringValue.source,
          SortStages.stringValueKey,
          Ordering.Tuple2(Ordering.Int.reverse, Ordering.String),
          stringValue,
          builderMap,
          dependencies,
        )

      case intLongKey: Plan.SortByIntLongKeyOp =>
        SortStages.shuffle(
          ctx,
          intLongKey.source,
          SortStages.intLongKey,
          Ordering.Int,
          intLongKey,
          builderMap,
          dependencies,
        )

      case intLongValue: Plan.SortByIntLongValueDescOp =>
        SortStages.shuffle(
          ctx,
          intLongValue.source,
          SortStages.intLongValueKey,
          Ordering.Tuple2(Ordering.Long.reverse, Ordering.Int),
          intLongValue,
          builderMap,
          dependencies,
        )

      case pby: Plan.PartitionByOp[_, _] =>
        val (sourceStageId, _) = buildStagesFromPlan(ctx, pby.source, builderMap, dependencies)
        val src = builderMap(sourceStageId)

        if (Operation.canBypassShuffle(pby, src.outputPartitioning, ctx.query.conf)) {
          val resultId = appendOperation(
            ctx,
            sourceStageId,
            PartitionByLocalOp[Any, Any](pby.numPartitions).asInstanceOf[Operation[Any, Any]],
            builderMap,
            dependencies,
          )
          (resultId, Some(pby))
        } else {
          val shuffleId = createShuffleStageUnified(
            ctx,
            Seq(sourceStageId),
            PartitionByWideOp(
              SimpleWideOpMeta(
                kind = WideOpKind.PartitionBy,
                numPartitions = pby.numPartitions,
              ),
            ),
            builderMap,
            dependencies,
          )
          (shuffleId, Some(pby))
        }

      case rep: Plan.RepartitionOp[_] =>
        val (sourceStageId, _) = buildStagesFromPlan(ctx, rep.source, builderMap, dependencies)
        val src = builderMap(sourceStageId)

        if (Operation.canBypassShuffle(rep, src.outputPartitioning, ctx.query.conf)) {
          val resultId = appendOperation(
            ctx,
            sourceStageId,
            RepartitionOp[Any](rep.numPartitions),
            builderMap,
            dependencies,
          )
          (resultId, Some(rep))
        } else {
          val shuffleId = createShuffleStageUnified(
            ctx,
            Seq(sourceStageId),
            RepartitionWideOp(
              SimpleWideOpMeta(
                kind = WideOpKind.Repartition,
                numPartitions = rep.numPartitions,
              ),
            ),
            builderMap,
            dependencies,
          )
          (shuffleId, Some(rep))
        }

      case coal: Plan.CoalesceOp[_] =>
        val (sourceStageId, _) = buildStagesFromPlan(ctx, coal.source, builderMap, dependencies)
        val src = builderMap(sourceStageId)

        if (Operation.canBypassShuffle(coal, src.outputPartitioning, ctx.query.conf)) {
          val resultId = appendOperation(
            ctx,
            sourceStageId,
            CoalesceOp[Any](coal.numPartitions),
            builderMap,
            dependencies,
          )
          (resultId, Some(coal))
        } else {
          val shuffleId = createShuffleStageUnified(
            ctx,
            Seq(sourceStageId),
            CoalesceWideOp(
              SimpleWideOpMeta(
                kind = WideOpKind.Coalesce,
                numPartitions = coal.numPartitions,
              ),
            ),
            builderMap,
            dependencies,
          )
          (shuffleId, Some(coal))
        }

      case joinOp: Plan.JoinOp[_, _, _] =>
        val (leftStageId, _) = buildStagesFromPlan(ctx, joinOp.left, builderMap, dependencies)
        val (rightStageId, _) = buildStagesFromPlan(ctx, joinOp.right, builderMap, dependencies)

        val numPartitions = ctx.query.conf.defaultShufflePartitions
        val shuffleId = createShuffleStageUnified(
          ctx,
          Seq(leftStageId, rightStageId),
          JoinWideOp(
            SimpleWideOpMeta(
              kind = WideOpKind.Join,
              numPartitions = numPartitions,
              joinStrategy = joinOp.joinStrategy,
              sides = Seq(Side.Left, Side.Right),
            ),
          ),
          builderMap,
          dependencies,
        )
        (shuffleId, Some(joinOp))

      case joinOp: Plan.LeftOuterJoinOp[_, _, _] =>
        buildOuterJoinStage(
          ctx,
          joinOp.left,
          joinOp.right,
          joinOp.joinStrategy,
          WideOpKind.LeftOuterJoin,
          LeftOuterJoinWideOp.apply,
          joinOp,
          builderMap,
          dependencies,
        )

      case joinOp: Plan.RightOuterJoinOp[_, _, _] =>
        buildOuterJoinStage(
          ctx,
          joinOp.left,
          joinOp.right,
          joinOp.joinStrategy,
          WideOpKind.RightOuterJoin,
          RightOuterJoinWideOp.apply,
          joinOp,
          builderMap,
          dependencies,
        )

      case joinOp: Plan.FullOuterJoinOp[_, _, _] =>
        buildOuterJoinStage(
          ctx,
          joinOp.left,
          joinOp.right,
          joinOp.joinStrategy,
          WideOpKind.FullOuterJoin,
          FullOuterJoinWideOp.apply,
          joinOp,
          builderMap,
          dependencies,
        )

      case cogroupOp: Plan.CoGroupOp[_, _, _] =>
        val (leftStageId, _) = buildStagesFromPlan(ctx, cogroupOp.left, builderMap, dependencies)
        val (rightStageId, _) = buildStagesFromPlan(ctx, cogroupOp.right, builderMap, dependencies)

        val numPartitions = ctx.query.conf.defaultShufflePartitions
        val shuffleId = createShuffleStageUnified(
          ctx,
          Seq(leftStageId, rightStageId),
          CoGroupWideOp(
            SimpleWideOpMeta(
              kind = WideOpKind.CoGroup,
              numPartitions = numPartitions,
              sides = Seq(Side.Left, Side.Right),
            ),
          ),
          builderMap,
          dependencies,
        )
        (shuffleId, Some(cogroupOp))

      case Plan.RelOp(rel, sources) if sources.nonEmpty =>
        val parts = RelStage.partitions(rel, sources, ctx.query)
        val stageId = ctx.freshId()
        putNewBuilder(
          builderMap,
          StageDraft(
            id = stageId,
            ops = Vector.empty[Operation[Any, Any]],
            inputSources = Seq(SourceInput(parts)),
            isShuffle = false,
            shuffleMeta = None,
            outputPartitioning = Some(PartitioningInfo.unknown(parts.size)),
          ),
        )
        (stageId, None)

      case Plan.RelOp(_, sources) if sources.isEmpty =>
        throw new IllegalArgumentException("Rel is not executed")

      case Plan.RelOp(rel, sources) =>
        val parts = RelStage.partitions(rel, sources, ctx.query)
        val source = Plan.Source(parts, Plan.SourceDescriptor.Unknown)
        buildStagesFromPlan(ctx, source, builderMap, dependencies)
    }
  }

  /**
   * Appends a narrow operation to an existing stage or creates a new stage if needed.
   */
  private[execution] def appendOperation(
      ctx: BuildContext,
      sourceStageId: StageId,
      op: Operation[Any, Any],
      builderMap: mutable.Map[StageId, StageDraft],
      dependencies: mutable.Map[StageId, mutable.Set[StageId]],
  ): StageId =
    StageBuilderParts.appendOperation(ctx, sourceStageId, op, builderMap, dependencies)

  /**
   * Builds a side-tagged shuffle stage for an outer join.
   */
  private def buildOuterJoinStage(
      ctx: BuildContext,
      left: Plan[_],
      right: Plan[_],
      joinStrategy: Option[Plan.JoinStrategy],
      kind: WideOpKind,
      wideOp: SimpleWideOpMeta => WideOp,
      plan: Plan[_],
      builderMap: mutable.Map[StageId, StageDraft],
      dependencies: mutable.Map[StageId, mutable.Set[StageId]],
  ): (StageId, Option[Plan[_]]) =
    StageBuilderParts.buildOuterJoinStage(
      ctx,
      left,
      right,
      joinStrategy,
      kind,
      wideOp,
      plan,
      builderMap,
      dependencies,
    )

  /**
   * Creates a shuffle stage using the unified builder approach.
   */
  private[execution] def createShuffleStageUnified(
      ctx: BuildContext,
      upstreamIds: Seq[StageId],
      wideOp: WideOp,
      builderMap: mutable.Map[StageId, StageDraft],
      dependencies: mutable.Map[StageId, mutable.Set[StageId]],
  ): StageId =
    StageBuilderParts.createShuffleStageUnified(
      ctx,
      upstreamIds,
      wideOp,
      builderMap,
      dependencies,
    )
