package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.internal.{EngineConfig, PartitionId, ShuffleId}
import com.ewoodbury.scarlet.core.{MemoryLimitExceededException, QueryOptions}
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.runtime.api.ShuffleService

/**
 * Assignment 784: the row-path broadcast join reserves the collected build side and its key index
 * on `query.memory`. With spilling off, a `memoryLimitBytes` of 1 byte fails with
 * [[MemoryLimitExceededException]]; with no limit or a generous one, results match. An empty build
 * reserves nothing and succeeds even at 1 byte. The reservation releases after success and after
 * failure.
 */
class TestBroadcastJoinExecutorMemoryLimit784
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach
    with ConfLifecycle:

  private val tiny = QueryOptions(memoryLimitBytes = Some(1L))
  private val generous = QueryOptions(memoryLimitBytes = Some(1L << 40))

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    EngineConfig.set(originalConf)
    ScarletRuntime.get.shuffle.clear()

  private def store(rows: Map[Int, Seq[(String, Int)]]): ShuffleId =
    ScarletRuntime.get.shuffle.write(
      ShuffleService.ShuffleData(rows.view.map { case (id, data) =>
        PartitionId(id) -> data
      }.toMap),
    )

  @SuppressWarnings(Array("org.wartremover.warts.Any", "org.wartremover.warts.ToString"))
  private def run(
      leftId: ShuffleId,
      rightId: ShuffleId,
      options: QueryOptions,
  ): Seq[String] =
    val query = QueryContext.of(EngineConfig.get, ScarletRuntime.get, options)
    val parts = new JoinExecutor(query).executeBroadcastHashJoin(leftId, rightId, 2)
    query.memory.usedBytes shouldBe 0L
    parts.flatMap(_.data).map(_.toString).sorted

  private def fresh(): (ShuffleId, ShuffleId) =
    val left = store(
      Map(0 -> Seq("a" -> 1, "b" -> 2), 1 -> Seq("c" -> 3)),
    )
    val right = store(
      Map(0 -> Seq("a" -> 10), 1 -> Seq("b" -> 20)),
    )
    (left, right)

  private val expected = Seq("(a,(1,10))", "(b,(2,20))")

  "a row-path broadcast join" should "match today with no limit, fail at 1 byte, and succeed again after failure" in {
    val (leftId, rightId) = fresh()
    run(leftId, rightId, QueryOptions()) shouldBe expected
    run(leftId, rightId, generous) shouldBe expected
    val thrown = intercept[MemoryLimitExceededException] { run(leftId, rightId, tiny) }
    thrown.limitBytes shouldBe 1L
    thrown.observedBytes should be > 1L
    // The failed reservation releases, so a later collect still works.
    run(leftId, rightId, generous) shouldBe expected
  }

  "a row-path broadcast join" should "reserve the smaller side when the left side is smaller" in {
    val smallLeft = store(Map(0 -> Seq("a" -> 1), 1 -> Seq.empty[(String, Int)]))
    val bigRight = store(
      Map(0 -> Seq("a" -> 10, "b" -> 20), 1 -> Seq("c" -> 30)),
    )
    run(smallLeft, bigRight, QueryOptions()) shouldBe Seq("(a,(1,10))")
    intercept[MemoryLimitExceededException] { run(smallLeft, bigRight, tiny) }
    run(smallLeft, bigRight, generous) shouldBe Seq("(a,(1,10))")
  }

  "a broadcast join with an empty build side" should "emit no matches and succeed at 1 byte" in {
    val (leftId, _) = fresh()
    val emptyRight = store(Map(0 -> Seq.empty[(String, Int)], 1 -> Seq.empty[(String, Int)]))
    run(leftId, emptyRight, QueryOptions()) shouldBe Seq.empty[String]
    run(leftId, emptyRight, tiny) shouldBe Seq.empty[String]
    run(leftId, emptyRight, generous) shouldBe Seq.empty[String]
  }
