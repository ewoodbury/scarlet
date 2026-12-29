package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{
  EngineConfig,
  Partition,
  PartitionId,
  ShuffleId,
  StageId,
}
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.runtime.local.LocalShuffleService

/**
 * Assignment 795: the shuffle copies in `ShuffleHandler` (sort-by range elements, keys, and
 * key/value pairs; repartition/coalesce data and pairs; distinct pair lists) are reserved against
 * the query's memory account, so a `memoryLimitBytes` limit fails with
 * [[MemoryLimitExceededException]] instead of holding the copies outside the limit. The
 * reservation is released when the shuffle write finishes or fails.
 */
@SuppressWarnings(Array("org.wartremover.warts.Any", "org.wartremover.warts.AsInstanceOf"))
class TestShuffleHandlerMemoryLimit795 extends AnyFlatSpec with Matchers:

  private val generous = QueryOptions(memoryLimitBytes = Some(1L << 40))
  private val oneByte = QueryOptions(memoryLimitBytes = Some(1L))

  private def stageInfo: StageBuilder.StageInfo =
    StageBuilder.StageInfo(
      id = StageId(0),
      stage = Stage.identity,
      inputSources = Seq.empty[StageBuilder.InputSource],
      isShuffleStage = false,
      wideOp = None,
      outputPartitioning = None,
    )

  private def sortGraph(numPartitions: Int): StageBuilder.StageGraph =
    val dependent = StageId(1)
    val meta = SortWideOpMeta[Int, Int](
      numPartitions = numPartitions,
      keyFunc = identity,
      ordering = Ordering.Int,
    )
    StageBuilder.StageGraph(
      stages = Map(
        dependent -> StageBuilder.StageInfo(
          id = dependent,
          stage = Stage.identity,
          inputSources = Seq.empty[StageBuilder.InputSource],
          isShuffleStage = true,
          wideOp = Some(SortByWideOp(meta)),
          outputPartitioning = None,
        ),
      ),
      dependencies = Map.empty[StageId, Set[StageId]],
      finalStageId = dependent,
    )

  private def handlerWith(
      options: QueryOptions,
  ): (ShuffleHandler, QueryContext, LocalShuffleService) =
    val shuffle = new LocalShuffleService
    val query =
      QueryContext.of(EngineConfig.get, ScarletRuntime.get.copy(shuffle = shuffle), options)
    (new ShuffleHandler(query), query, shuffle)

  private def recordsIn(shuffle: LocalShuffleService, shuffleId: ShuffleId, n: Int) =
    (0 until n).flatMap { partitionIdx =>
      shuffle.readPartition[Any, Any](shuffleId, PartitionId(partitionIdx)).data
    }

  "handleRepartitionOrCoalesceOutput" should "shuffle every element with no limit" in {
    val (handler, query, shuffle) = handlerWith(QueryOptions())
    val results = Seq(Partition(Seq[Any](1, 2)), Partition(Seq[Any](3)))

    val shuffleId = handler.handleRepartitionOrCoalesceOutput(stageInfo, results, 2)

    val shuffled = recordsIn(shuffle, shuffleId, 2)
    shuffled.size shouldBe 3
    shuffled.map(_._1).toSet shouldBe Set[Any](1, 2, 3)
    query.memory.usedBytes shouldBe 0L
  }

  it should "fail with MemoryLimitExceededException under a 1 byte limit and release" in {
    val (handler, query, _) = handlerWith(oneByte)
    val results = Seq(Partition(Seq[Any](1, 2)), Partition(Seq[Any](3)))

    intercept[MemoryLimitExceededException] {
      handler.handleRepartitionOrCoalesceOutput(stageInfo, results, 2)
    }
    query.memory.usedBytes shouldBe 0L
  }

  it should "succeed under a generous limit and release" in {
    val (handler, query, shuffle) = handlerWith(generous)
    val results = Seq(Partition(Seq[Any](1, 2)), Partition(Seq[Any](3)))

    val shuffleId = handler.handleRepartitionOrCoalesceOutput(stageInfo, results, 2)

    recordsIn(shuffle, shuffleId, 2).size shouldBe 3
    query.memory.usedBytes shouldBe 0L
  }

  it should "succeed on empty input under a 1 byte limit" in {
    val (handler, query, shuffle) = handlerWith(oneByte)

    val shuffleId = handler.handleRepartitionOrCoalesceOutput(stageInfo, Seq.empty, 2)

    recordsIn(shuffle, shuffleId, 2) shouldBe empty
    query.memory.usedBytes shouldBe 0L
  }

  "handleDistinctOutput" should "shuffle one copy per mapper partition with no limit" in {
    val (handler, query, shuffle) = handlerWith(QueryOptions())
    val results = Seq(
      Partition(Seq[Any](1, 1, 2)),
      Partition(Seq[Any](2, 2, 3)),
    )

    val shuffleId = handler.handleDistinctOutput(stageInfo, results, numPartitions = 4)

    val shuffled = recordsIn(shuffle, shuffleId, 4)
    shuffled.size shouldBe 4
    shuffled.map(_._1).toSet shouldBe Set[Any](1, 2, 3)
    query.memory.usedBytes shouldBe 0L
  }

  it should "fail with MemoryLimitExceededException under a 1 byte limit and release" in {
    val (handler, query, _) = handlerWith(oneByte)
    val results = Seq(
      Partition(Seq[Any](1, 1, 2)),
      Partition(Seq[Any](2, 2, 3)),
    )

    intercept[MemoryLimitExceededException] {
      handler.handleDistinctOutput(stageInfo, results, numPartitions = 4)
    }
    query.memory.usedBytes shouldBe 0L
  }

  it should "succeed under a generous limit and release" in {
    val (handler, query, shuffle) = handlerWith(generous)
    val results = Seq(
      Partition(Seq[Any](1, 1, 2)),
      Partition(Seq[Any](2, 2, 3)),
    )

    val shuffleId = handler.handleDistinctOutput(stageInfo, results, numPartitions = 4)

    recordsIn(shuffle, shuffleId, 4).size shouldBe 4
    query.memory.usedBytes shouldBe 0L
  }

  it should "succeed on empty input under a 1 byte limit" in {
    val (handler, query, shuffle) = handlerWith(oneByte)

    val shuffleId = handler.handleDistinctOutput(stageInfo, Seq.empty, numPartitions = 2)

    recordsIn(shuffle, shuffleId, 2) shouldBe empty
    query.memory.usedBytes shouldBe 0L
  }

  "handleSortByRangePartitionedOutput" should "shuffle every element with no limit" in {
    val (handler, query, shuffle) = handlerWith(QueryOptions())
    val results = Seq(
      Partition(Seq(1, 2, 3)),
      Partition(Seq(4, 5)),
    )

    val shuffleId =
      handler.handleSortByRangePartitionedOutput(stageInfo, results, sortGraph(2), StageId(1))

    val shuffled = recordsIn(shuffle, shuffleId, 2)
    shuffled.size shouldBe 5
    shuffled.map(_._1).toSet shouldBe Set[Any](1, 2, 3, 4, 5)
    query.memory.usedBytes shouldBe 0L
  }

  it should "fail with MemoryLimitExceededException under a 1 byte limit and release" in {
    val (handler, query, _) = handlerWith(oneByte)
    val results = Seq(
      Partition(Seq(1, 2, 3)),
      Partition(Seq(4, 5)),
    )

    intercept[MemoryLimitExceededException] {
      handler.handleSortByRangePartitionedOutput(stageInfo, results, sortGraph(2), StageId(1))
    }
    query.memory.usedBytes shouldBe 0L
  }

  it should "succeed under a generous limit and release" in {
    val (handler, query, shuffle) = handlerWith(generous)
    val results = Seq(
      Partition(Seq(1, 2, 3)),
      Partition(Seq(4, 5)),
    )

    val shuffleId =
      handler.handleSortByRangePartitionedOutput(stageInfo, results, sortGraph(2), StageId(1))

    recordsIn(shuffle, shuffleId, 2).size shouldBe 5
    query.memory.usedBytes shouldBe 0L
  }

  it should "succeed on empty input under a 1 byte limit" in {
    val (handler, query, shuffle) = handlerWith(oneByte)

    val shuffleId =
      handler.handleSortByRangePartitionedOutput(stageInfo, Seq.empty, sortGraph(2), StageId(1))

    recordsIn(shuffle, shuffleId, 2) shouldBe empty
    query.memory.usedBytes shouldBe 0L
  }
