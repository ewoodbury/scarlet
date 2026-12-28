package com.ewoodbury.scarlet.runtime

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.internal.Partition
import com.ewoodbury.scarlet.core.{MemoryLimitExceededException, QueryOptions}
import com.ewoodbury.scarlet.runtime.api.ShuffleService
import com.ewoodbury.scarlet.runtime.local.{HashPartitioner, LocalShuffleService}

/**
 * Assignment 796: `LocalShuffleService.partitionByKey` bounds its copied partition buffers by
 * `QueryOptions.current.memoryLimitBytes`. With no limit, partition contents, ids, and order stay
 * as before; a refused estimate fails with [[MemoryLimitExceededException]].
 */
class TestLocalShuffleMemoryLimit796 extends AnyFlatSpec with Matchers:

  private val service = new LocalShuffleService
  private val partitioner = new HashPartitioner

  private val data: Seq[Partition[(String, Int)]] = Seq(
    Partition(Seq("a" -> 1, "b" -> 2, "a" -> 3)),
    Partition(Seq("c" -> 4, "b" -> 5)),
  )

  private def byId(
      result: ShuffleService.ShuffleData[String, Int],
  ): Map[Int, List[(String, Int)]] =
    result.partitionedData.map { case (id, rows) => (id.toInt, rows.toList) }.toMap

  "partitionByKey" should "return the same partitions with no limit" in {
    val result = byId(service.partitionByKey(data, 4, partitioner))
    result.keySet shouldBe Set(0, 1, 2, 3)
    result.values.flatten.toList should contain theSameElementsAs
      List(("a", 1), ("b", 2), ("a", 3), ("c", 4), ("b", 5))
    byId(service.partitionByKey(data, 4, partitioner)) shouldBe result
  }

  it should "fail under a small limit and succeed under a generous one" in {
    val thrown = intercept[MemoryLimitExceededException] {
      QueryOptions.using(QueryOptions(memoryLimitBytes = Some(1L))) {
        service.partitionByKey(data, 4, partitioner)
      }
    }
    thrown.limitBytes shouldBe 1L
    thrown.observedBytes shouldBe 320L
    QueryOptions.using(QueryOptions(memoryLimitBytes = Some(1_000_000L))) {
      byId(service.partitionByKey(data, 4, partitioner)) should have size 4
    }
  }

  it should "succeed under a one-byte limit on empty input" in {
    QueryOptions.using(QueryOptions(memoryLimitBytes = Some(1L))) {
      byId(service.partitionByKey(Seq.empty[Partition[(String, Int)]], 4, partitioner)) shouldBe
        Map(
          0 -> List.empty[(String, Int)],
          1 -> List.empty[(String, Int)],
          2 -> List.empty[(String, Int)],
          3 -> List.empty[(String, Int)],
        )
    }
  }

  it should "keep today's behavior for zero partitions on empty input" in {
    service
      .partitionByKey(Seq.empty[Partition[(String, Int)]], 0, partitioner)
      .partitionedData
      .isEmpty shouldBe true
  }

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def withNullData: Seq[Partition[(String, Int)]] =
    Seq(Partition(Seq((null: String) -> 1, "a" -> 2)))

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def nullExpected: List[(String, Int)] = List((null, 1), ("a", 2))

  it should "route null keys to partition 0 like today" in {
    val result = byId(service.partitionByKey(withNullData, 4, partitioner))
    result(0).size shouldBe 1
    result.values.flatten.toList should contain theSameElementsAs nullExpected
  }
