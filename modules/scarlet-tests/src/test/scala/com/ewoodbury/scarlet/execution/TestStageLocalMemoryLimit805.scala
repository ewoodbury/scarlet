package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.internal.Partition
import com.ewoodbury.scarlet.core.{MemoryLimitExceededException, QueryOptions}

/**
 * Assignment 805: the local group, count, reduce, and sort operators in `Stage` check their
 * grouped or sorted working sets against `QueryOptions.current.memoryLimitBytes` on the task
 * thread. The query `MemoryAccount` is not visible on a task thread, so the bound is enforced
 * against the options here and is not shared with the query account. A 1-byte limit refuses a
 * non-empty working set, a generous limit and no limit keep today's rows, and an empty input
 * estimates zero and succeeds under any limit. Null keys keep today's behavior: dropped by the
 * grouped operators.
 */
@SuppressWarnings(Array("org.wartremover.warts.Null"))
class TestStageLocalMemoryLimit805 extends AnyFlatSpec with Matchers:

  private val tiny = QueryOptions(memoryLimitBytes = Some(1L))
  private val generous = QueryOptions(memoryLimitBytes = Some(1L << 40))

  private val rows: Seq[(Int, String)] = Seq((2, "b"), (1, "a"), (2, "c"), (1, "d"))

  private def grouped(
      data: Seq[(Int, String)],
  ): Vector[(Int, Vector[String])] =
    Stage
      .groupByKeyLocal[Int, String]
      .execute(Partition(data))
      .data
      .toVector
      .map { case (key, values) => (key, values.toVector) }
      .sortBy(_._1)

  private def counted(data: Seq[(Int, String)]): Vector[(Int, Int)] =
    Stage
      .countByKeyLocal[Int, String]
      .execute(Partition(data))
      .data
      .toVector
      .sortBy(_._1)

  private def reduced(data: Seq[(Int, String)]): Vector[(Int, String)] =
    Stage
      .reduceByKeyLocal[Int, String]((left, right) => left + right)
      .execute(Partition(data))
      .data
      .toVector
      .sortBy(_._1)

  private def sorted(data: Seq[(Int, String)]): Vector[String] =
    Stage
      .sortLocal[Int, String](Ordering.Int)
      .execute(Partition(data))
      .data
      .toVector

  private val groupedExpected: Vector[(Int, Vector[String])] =
    Vector((1, Vector("a", "d")), (2, Vector("b", "c")))
  private val countedExpected: Vector[(Int, Int)] = Vector((1, 2), (2, 2))
  private val reducedExpected: Vector[(Int, String)] = Vector((1, "ad"), (2, "bc"))

  "groupByKeyLocal under a tiny memory limit" should "fail with MemoryLimitExceededException" in {
    intercept[MemoryLimitExceededException] {
      QueryOptions.using(tiny)(grouped(rows))
    }
  }

  it should "match the unlimited result with no limit and with a generous limit" in {
    grouped(rows) shouldBe groupedExpected
    QueryOptions.using(generous)(grouped(rows)) shouldBe groupedExpected
  }

  "countByKeyLocal under a tiny memory limit" should "fail with MemoryLimitExceededException" in {
    intercept[MemoryLimitExceededException] {
      QueryOptions.using(tiny)(counted(rows))
    }
  }

  it should "match the unlimited result with no limit and with a generous limit" in {
    counted(rows) shouldBe countedExpected
    QueryOptions.using(generous)(counted(rows)) shouldBe countedExpected
  }

  "reduceByKeyLocal under a tiny memory limit" should "fail with MemoryLimitExceededException" in {
    intercept[MemoryLimitExceededException] {
      QueryOptions.using(tiny)(reduced(rows))
    }
  }

  it should "match the unlimited result with no limit and with a generous limit" in {
    reduced(rows) shouldBe reducedExpected
    QueryOptions.using(generous)(reduced(rows)) shouldBe reducedExpected
  }

  "sortLocal under a tiny memory limit" should "fail with MemoryLimitExceededException" in {
    intercept[MemoryLimitExceededException] {
      QueryOptions.using(tiny)(sorted(rows))
    }
  }

  it should "match the unlimited result with no limit and with a generous limit" in {
    sorted(rows) shouldBe Vector("a", "d", "b", "c")
    QueryOptions.using(generous)(sorted(rows)) shouldBe Vector("a", "d", "b", "c")
  }

  "empty inputs" should "succeed under a 1-byte limit" in {
    QueryOptions.using(tiny)(grouped(Seq.empty[(Int, String)])) shouldBe
      Vector.empty[(Int, Vector[String])]
    QueryOptions.using(tiny)(counted(Seq.empty[(Int, String)])) shouldBe
      Vector.empty[(Int, Int)]
    QueryOptions.using(tiny)(reduced(Seq.empty[(Int, String)])) shouldBe
      Vector.empty[(Int, String)]
    QueryOptions.using(tiny)(sorted(Seq.empty[(Int, String)])) shouldBe Vector.empty[String]
  }

  "null keys" should "be dropped, keeping today's behavior" in {
    val withNulls: Seq[(java.lang.Integer, String)] =
      Seq((2, "b"), (null, "n"), (1, "a"), (2, "c"), (null, "q"))
    Stage
      .groupByKeyLocal[java.lang.Integer, String]
      .execute(Partition(withNulls))
      .data
      .toVector
      .map { case (key, values) => (key, values.toVector) }
      .sortBy(_._1.toString) shouldBe Vector(
      (java.lang.Integer.valueOf(1), Vector("a")),
      (java.lang.Integer.valueOf(2), Vector("b", "c")),
    )
    Stage
      .countByKeyLocal[java.lang.Integer, String]
      .execute(Partition(withNulls))
      .data
      .toVector
      .sortBy(_._1.toString) shouldBe Vector(
      (java.lang.Integer.valueOf(1), 1),
      (java.lang.Integer.valueOf(2), 2),
    )
    Stage
      .reduceByKeyLocal[java.lang.Integer, String]((left, right) => left + right)
      .execute(Partition(withNulls))
      .data
      .toVector
      .sortBy(_._1.toString) shouldBe Vector(
      (java.lang.Integer.valueOf(1), "a"),
      (java.lang.Integer.valueOf(2), "bc"),
    )
  }
