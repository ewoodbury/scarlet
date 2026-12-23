package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.core.{Partition, Plan, StageId, TypedSet}

// Stage fixtures build existential WideOp values the production types erase.
@SuppressWarnings(Array("org.wartremover.warts.Any"))
class TestShuffleWriteReason extends AnyFlatSpec with Matchers {

  private def sortByStage(id: Int, numPartitions: Int): StageBuilder.StageInfo =
    StageBuilder.StageInfo(
      id = StageId(id),
      stage = Stage.identity,
      inputSources = Seq(
        StageBuilder.ShuffleInput(StageId(0), None, numPartitions),
      ),
      isShuffleStage = true,
      wideOp = Some(
        SortByWideOp(
          SortWideOpMeta(
            numPartitions = numPartitions,
            keyFunc = (x: Int) => x,
            ordering = Ordering.Int,
          ),
        ),
      ),
      outputPartitioning = None,
    )

  private def simpleWideStage(
      id: Int,
      wideOp: WideOp,
  ): StageBuilder.StageInfo =
    StageBuilder.StageInfo(
      id = StageId(id),
      stage = Stage.identity,
      inputSources = Seq.empty[StageBuilder.InputSource],
      isShuffleStage = true,
      wideOp = Some(wideOp),
      outputPartitioning = None,
    )

  private def partitionByStage(id: Int, numPartitions: Int): StageBuilder.StageInfo =
    simpleWideStage(
      id,
      PartitionByWideOp(
        SimpleWideOpMeta(kind = WideOpKind.PartitionBy, numPartitions = numPartitions),
      ),
    )

  private def repartitionStage(id: Int, numPartitions: Int): StageBuilder.StageInfo =
    simpleWideStage(
      id,
      RepartitionWideOp(
        SimpleWideOpMeta(kind = WideOpKind.Repartition, numPartitions = numPartitions),
      ),
    )

  private def distinctStage(id: Int, numPartitions: Int): StageBuilder.StageInfo =
    simpleWideStage(
      id,
      DistinctWideOp(
        SimpleWideOpMeta(kind = WideOpKind.Distinct, numPartitions = numPartitions),
      ),
    )

  private def groupByStage(id: Int): StageBuilder.StageInfo =
    simpleWideStage(
      id,
      GroupByKeyWideOp(
        SimpleWideOpMeta(kind = WideOpKind.GroupByKey, numPartitions = 4),
      ),
    )

  private def reduceByStage(id: Int, reduceFunc: (Int, Int) => Int): StageBuilder.StageInfo =
    simpleWideStage(
      id,
      ReduceByKeyWideOp(
        ReduceWideOpMeta(numPartitions = 4, reduceFunc = reduceFunc),
      ),
    )

  "ShuffleWriteReason.forDependents" should "prefer sortBy regardless of dependent order" in {
    val sortByFirst = Seq(sortByStage(1, 8), partitionByStage(2, 3))
    val sortByLast = Seq(partitionByStage(2, 3), sortByStage(1, 8))

    ShuffleWriteReason.forDependents(sortByFirst) shouldBe ShuffleWriteReason.DownstreamSortBy
    ShuffleWriteReason.forDependents(sortByLast) shouldBe ShuffleWriteReason.DownstreamSortBy
  }

  it should "prefer partitionBy over repartition" in {
    val dependents = Seq(repartitionStage(1, 5), partitionByStage(2, 3))

    ShuffleWriteReason.forDependents(dependents) shouldBe
      ShuffleWriteReason.DownstreamPartitionBy(3)
  }

  it should "use the repartition target count for repartition dependents" in {
    val dependents = Seq(repartitionStage(1, 5))

    ShuffleWriteReason.forDependents(dependents) shouldBe
      ShuffleWriteReason.DownstreamRepartition(5)
  }

  it should "hash by element when every dependent is distinct" in {
    val dependents = Seq(distinctStage(1, 4), distinctStage(2, 4))

    ShuffleWriteReason.forDependents(dependents) shouldBe ShuffleWriteReason.DownstreamDistinct(4)
  }

  it should "refuse a distinct dependent mixed with another shuffle" in {
    val dependents = Seq(distinctStage(1, 4), groupByStage(2))

    an[IllegalStateException] should be thrownBy ShuffleWriteReason.forDependents(dependents)
  }

  it should "fall back to a generic keyed write for groupByKey dependents" in {
    val dependents = Seq(groupByStage(1))

    ShuffleWriteReason.forDependents(dependents) shouldBe ShuffleWriteReason.DownstreamShuffle
  }

  it should "select a combine write when every dependent is the same reduceByKey" in {
    val add = (a: Int, b: Int) => a + b
    val dependents = Seq(reduceByStage(1, add), reduceByStage(2, add))

    ShuffleWriteReason.forDependents(dependents) match {
      case ShuffleWriteReason.DownstreamReduceByKey(n, fn) =>
        n shouldBe 4
        (fn: AnyRef) should be theSameInstanceAs add
      case other => fail(s"expected DownstreamReduceByKey, got $other")
    }
  }

  it should "skip combine when reduceByKey functions differ by reference" in {
    val add = (a: Int, b: Int) => a + b
    val alsoAdd = (a: Int, b: Int) => a + b
    val dependents = Seq(reduceByStage(1, add), reduceByStage(2, alsoAdd))

    ShuffleWriteReason.forDependents(dependents) shouldBe ShuffleWriteReason.DownstreamShuffle
  }

  it should "skip combine for a groupByKey plus reduceByKey diamond" in {
    val add = (a: Int, b: Int) => a + b
    val dependents = Seq(groupByStage(1), reduceByStage(2, add))

    ShuffleWriteReason.forDependents(dependents) shouldBe ShuffleWriteReason.DownstreamShuffle
  }

  it should "prefer partitionBy over reduceByKey combine" in {
    val add = (a: Int, b: Int) => a + b
    val dependents = Seq(reduceByStage(1, add), partitionByStage(2, 3))

    ShuffleWriteReason.forDependents(dependents) shouldBe
      ShuffleWriteReason.DownstreamPartitionBy(3)
  }

  it should "fall back to a generic keyed write when no dependent carries a wide op" in {
    val dependents = Seq(
      StageBuilder.StageInfo(
        id = StageId(1),
        stage = Stage.identity,
        inputSources = Seq.empty[StageBuilder.InputSource],
        isShuffleStage = true,
        wideOp = None,
        outputPartitioning = None,
      ),
    )

    ShuffleWriteReason.forDependents(dependents) shouldBe ShuffleWriteReason.DownstreamShuffle
  }

  it should "select reason consistently for graphs built from a diamond plan" in {
    // A plan where both a partitionBy and a sortBy stage consume the same upstream (via union of
    // separate branches); each branch builds its own upstream stage, but the reason function must
    // still be order-independent if a stage ever feeds both.
    EngineConfig.set(EngineConfig(defaultPartitions = 4))
    try {
      val source: Plan[Int] = Plan.Source(Seq(Partition(Seq(1, 2, 3))))
      val kv = Plan.MapOp(source, (x: Int) => (x % 3, x))
      val graph = StageBuilder.buildStageGraph(
        TypedSet.union[(Int, Int)](
          Plan.PartitionByOp(kv, 8),
          Plan.SortByOp(kv, identity, summon[Ordering[(Int, Int)]]),
        ),
      )

      graph.stages.values.count(_.isShuffleStage) should be >= 2
    } finally EngineConfig.set(EngineConfig())
  }
}
