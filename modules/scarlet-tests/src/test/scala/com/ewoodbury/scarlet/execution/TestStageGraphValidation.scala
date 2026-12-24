package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, Partition, Plan, StageId, TypedAggregate}

// Hand-built graphs use existential StageInfo values the production types erase.
@SuppressWarnings(Array("org.wartremover.warts.Any"))
class TestStageGraphValidation extends AnyFlatSpec with Matchers {

  private def stageInfo(
      id: Int,
      inputSources: Seq[StageBuilder.InputSource] = Seq.empty,
      isShuffleStage: Boolean = false,
      wideOp: Option[WideOp] = None,
      outputPartitioning: Option[PartitioningInfo] = None,
      ops: Vector[Operation[?, ?]] = Vector.empty,
  ): StageBuilder.StageInfo =
    StageBuilder.StageInfo(
      id = StageId(id),
      stage = Stage.identity,
      inputSources = inputSources,
      isShuffleStage = isShuffleStage,
      wideOp = wideOp,
      outputPartitioning = outputPartitioning,
      ops = ops,
    )

  private def groupByWideOp(numPartitions: Int = 4): WideOp =
    GroupByKeyWideOp(
      SimpleWideOpMeta(kind = WideOpKind.GroupByKey, numPartitions = numPartitions),
    )

  private def graph(
      stages: Seq[StageBuilder.StageInfo],
      dependencies: Map[StageId, Set[StageId]] = Map.empty,
      finalStageId: StageId,
  ): StageBuilder.StageGraph =
    StageBuilder.StageGraph(stages.map(s => s.id -> s).toMap, dependencies, finalStageId)

  private def shuffleInput(
      stageId: Int,
      side: Option[StageBuilder.Side] = None,
      numPartitions: Int = 4,
  ): StageBuilder.InputSource =
    StageBuilder.ShuffleInput(StageId(stageId), side, numPartitions)

  "validateStageGraph" should "accept a single narrow stage" in {
    val g = graph(stages = Seq(stageInfo(0)), finalStageId = StageId(0))

    StageBuilder.validateStageGraph(g)
  }

  it should "accept a valid multi-stage graph with a shuffle boundary" in {
    val g = graph(
      stages = Seq(
        stageInfo(0),
        stageInfo(
          1,
          inputSources = Seq(shuffleInput(0)),
          isShuffleStage = true,
          wideOp = Some(groupByWideOp()),
          outputPartitioning = Some(PartitioningInfo.hash(4)),
        ),
      ),
      dependencies = Map(StageId(1) -> Set(StageId(0))),
      finalStageId = StageId(1),
    )

    StageBuilder.validateStageGraph(g)
  }

  it should "accept a valid join graph with proper side markers" in {
    val g = graph(
      stages = Seq(
        stageInfo(0),
        stageInfo(1),
        stageInfo(
          2,
          inputSources = Seq(
            shuffleInput(0, Some(StageBuilder.Side.Left)),
            shuffleInput(1, Some(StageBuilder.Side.Right)),
          ),
          isShuffleStage = true,
          wideOp = Some(JoinWideOp(SimpleWideOpMeta(kind = WideOpKind.Join, numPartitions = 4))),
        ),
      ),
      dependencies = Map(StageId(2) -> Set(StageId(0), StageId(1))),
      finalStageId = StageId(2),
    )

    StageBuilder.validateStageGraph(g)
  }

  it should "reject a missing final stage" in {
    val g = graph(stages = Seq(stageInfo(0)), finalStageId = StageId(7))

    val e = the[IllegalStateException] thrownBy StageBuilder.validateStageGraph(g)
    e.getMessage should include("Final stage ID")
  }

  it should "reject a dependency on a missing stage" in {
    val g = graph(
      stages = Seq(stageInfo(0), stageInfo(1, inputSources = Seq(shuffleInput(9)))),
      dependencies = Map(StageId(1) -> Set(StageId(9))),
      finalStageId = StageId(1),
    )

    an[IllegalStateException] should be thrownBy StageBuilder.validateStageGraph(g)
  }

  it should "reject a stage present in dependencies but absent from the stages map" in {
    val g = graph(
      stages = Seq(stageInfo(0)),
      dependencies = Map(StageId(1) -> Set(StageId(0))),
      finalStageId = StageId(0),
    )

    an[IllegalStateException] should be thrownBy StageBuilder.validateStageGraph(g)
  }

  it should "reject a self-dependency" in {
    val g = graph(
      stages = Seq(stageInfo(0)),
      dependencies = Map(StageId(0) -> Set(StageId(0))),
      finalStageId = StageId(0),
    )

    val e = the[IllegalStateException] thrownBy StageBuilder.validateStageGraph(g)
    e.getMessage should include("self-cycle")
  }

  it should "reject a cycle" in {
    val g = graph(
      stages = Seq(stageInfo(0), stageInfo(1)),
      dependencies = Map(
        StageId(0) -> Set(StageId(1)),
        StageId(1) -> Set(StageId(0)),
      ),
      finalStageId = StageId(0),
    )

    an[IllegalStateException] should be thrownBy StageBuilder.validateStageGraph(g)
  }

  it should "reject an orphaned stage unreachable from the final stage" in {
    val g = graph(
      stages = Seq(stageInfo(0), stageInfo(1)),
      dependencies = Map.empty[StageId, Set[StageId]],
      finalStageId = StageId(0),
    )

    an[IllegalStateException] should be thrownBy StageBuilder.validateStageGraph(g)
  }

  it should "reject stage IDs that do not start from 0" in {
    val g = graph(
      stages = Seq(stageInfo(1), stageInfo(2)),
      dependencies = Map(StageId(2) -> Set(StageId(1))),
      finalStageId = StageId(2),
    )

    an[IllegalStateException] should be thrownBy StageBuilder.validateStageGraph(g)
  }

  it should "reject a shuffle stage without wide operation metadata" in {
    val g = graph(
      stages = Seq(
        stageInfo(0),
        stageInfo(1, inputSources = Seq(shuffleInput(0)), isShuffleStage = true, wideOp = None),
      ),
      dependencies = Map(StageId(1) -> Set(StageId(0))),
      finalStageId = StageId(1),
    )

    an[IllegalStateException] should be thrownBy StageBuilder.validateStageGraph(g)
  }

  it should "reject a multi-input shuffle stage missing side markers" in {
    val g = graph(
      stages = Seq(
        stageInfo(0),
        stageInfo(1),
        stageInfo(
          2,
          inputSources = Seq(shuffleInput(0, None), shuffleInput(1, None)),
          isShuffleStage = true,
          wideOp = Some(JoinWideOp(SimpleWideOpMeta(kind = WideOpKind.Join, numPartitions = 4))),
        ),
      ),
      dependencies = Map(StageId(2) -> Set(StageId(0), StageId(1))),
      finalStageId = StageId(2),
    )

    val e = the[IllegalStateException] thrownBy StageBuilder.validateStageGraph(g)
    e.getMessage should include("without side markers")
  }

  it should "reject a shuffle stage built on a ChainedStage" in {
    val chained = Stage.ChainedStage(Stage.map((x: Int) => x), Stage.map((x: Int) => x))
    val g = graph(
      stages = Seq(
        stageInfo(0),
        StageBuilder.StageInfo(
          id = StageId(1),
          stage = chained,
          inputSources = Seq(shuffleInput(0)),
          isShuffleStage = true,
          wideOp = Some(groupByWideOp()),
          outputPartitioning = None,
        ),
      ),
      dependencies = Map(StageId(1) -> Set(StageId(0))),
      finalStageId = StageId(1),
    )

    val e = the[IllegalStateException] thrownBy StageBuilder.validateStageGraph(g)
    e.getMessage should include("ChainedStage")
  }

  it should "reject a two-input shuffle stage whose inputs are not both ShuffleInputs" in {
    val g = graph(
      stages = Seq(
        stageInfo(0),
        stageInfo(1),
        stageInfo(
          2,
          inputSources = Seq(
            shuffleInput(0, Some(StageBuilder.Side.Left)),
            StageBuilder.StageOutput(StageId(1)),
          ),
          isShuffleStage = true,
          wideOp = Some(JoinWideOp(SimpleWideOpMeta(kind = WideOpKind.Join, numPartitions = 4))),
        ),
      ),
      dependencies = Map(StageId(2) -> Set(StageId(0), StageId(1))),
      finalStageId = StageId(2),
    )

    val e = the[IllegalStateException] thrownBy StageBuilder.validateStageGraph(g)
    e.getMessage should include("ShuffleInputs")
  }

  it should "reject a multi-input shuffle stage with duplicate side markers" in {
    val g = graph(
      stages = Seq(
        stageInfo(0),
        stageInfo(1),
        stageInfo(
          2,
          inputSources = Seq(
            shuffleInput(0, Some(StageBuilder.Side.Left)),
            shuffleInput(1, Some(StageBuilder.Side.Left)),
          ),
          isShuffleStage = true,
          wideOp = Some(JoinWideOp(SimpleWideOpMeta(kind = WideOpKind.Join, numPartitions = 4))),
        ),
      ),
      dependencies = Map(StageId(2) -> Set(StageId(0), StageId(1))),
      finalStageId = StageId(2),
    )

    an[IllegalStateException] should be thrownBy StageBuilder.validateStageGraph(g)
  }

  it should "reject a multi-input shuffle stage with mismatched partition counts" in {
    val g = graph(
      stages = Seq(
        stageInfo(0),
        stageInfo(1),
        stageInfo(
          2,
          inputSources = Seq(
            shuffleInput(0, Some(StageBuilder.Side.Left), numPartitions = 4),
            shuffleInput(1, Some(StageBuilder.Side.Right), numPartitions = 8),
          ),
          isShuffleStage = true,
          wideOp = Some(JoinWideOp(SimpleWideOpMeta(kind = WideOpKind.Join, numPartitions = 4))),
        ),
      ),
      dependencies = Map(StageId(2) -> Set(StageId(0), StageId(1))),
      finalStageId = StageId(2),
    )

    an[IllegalStateException] should be thrownBy StageBuilder.validateStageGraph(g)
  }

  it should "reject hash partitioning with a non-positive partition count" in {
    val g = graph(
      stages = Seq(
        stageInfo(0, outputPartitioning = Some(PartitioningInfo.hash(0))),
      ),
      finalStageId = StageId(0),
    )

    an[IllegalStateException] should be thrownBy StageBuilder.validateStageGraph(g)
  }

  it should "reject excessively large partition counts" in {
    val g = graph(
      stages = Seq(
        stageInfo(
          0,
          outputPartitioning = Some(PartitioningInfo.unknown(PartitioningInfo.MaxPartitions + 1)),
        ),
      ),
      finalStageId = StageId(0),
    )

    an[IllegalStateException] should be thrownBy StageBuilder.validateStageGraph(g)
  }

  it should "reject a non-shuffle wide-op stage with chained narrow ops" in {
    val g = graph(
      Seq(
        stageInfo(0),
        stageInfo(
          1,
          inputSources = Seq(StageBuilder.StageOutput(StageId(0))),
          wideOp = Some(DistinctWideOp(SimpleWideOpMeta(WideOpKind.Distinct, 1))),
          ops = Vector(FilterOp[Any](_ => true)),
        ),
      ),
      Map(StageId(1) -> Set(StageId(0))),
      StageId(1),
    )
    val e = the[IllegalStateException] thrownBy StageBuilder.validateStageGraph(g)
    e.getMessage should include("empty ops")
  }

  it should "validate graphs produced by real plans without error" in {
    EngineConfig.set(EngineConfig())
    try {
      val source: Plan[(String, Int)] =
        Plan.Source(Seq(Partition(Seq("a" -> 1, "b" -> 2, "a" -> 3))))
      val plan =
        TypedAggregate.group(Plan.MapOp(source, (x: (String, Int)) => x))
      val g = StageBuilder.buildStageGraph(plan)

      StageBuilder.validateStageGraph(g)
    } finally EngineConfig.set(EngineConfig())
  }
}
