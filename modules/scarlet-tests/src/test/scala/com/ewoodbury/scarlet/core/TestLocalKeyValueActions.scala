package com.ewoodbury.scarlet.core

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.internal.{Partition, Plan}
import com.ewoodbury.scarlet.runtime.ScarletRuntime

class TestLocalKeyValueActions extends AnyFlatSpec with Matchers {
  val toDataset: [T] => (seq: Seq[T]) => Dataset[T] = [T] =>
    (seq: Seq[T]) => DatasetPlans(Plan.Source(Seq(Partition(seq))))

  "Executor" should "execute a simple reduceByKey operation" in {
    ScarletRuntime.get.shuffle.clear() // Clean state for test isolation
    val source = toDataset(Seq(1 -> "one", 2 -> "two", 3 -> "three"))
    val result = source.reduceByKey[Int, String]((a, b) => a + b).collect().toMap
    val expected = Map(1 -> "one", 2 -> "two", 3 -> "three")

    result shouldEqual expected
  }

  it should "execute a simple reduceByKey operation with multiple elements" in {
    ScarletRuntime.get.shuffle.clear() // Clean state for test isolation
    val source = toDataset(Seq("one" -> 1, "one" -> 1, "two" -> 2, "two" -> 2))
    val result = source.reduceByKey[String, Int]((a, b) => a + b).collect().toMap
    val expected = Map("one" -> 2, "two" -> 4)

    result shouldEqual expected
  }

  it should "execute a simple groupByKey operation" in {
    ScarletRuntime.get.shuffle.clear() // Clean state for test isolation
    val source = toDataset(Seq("one" -> 1, "one" -> 1, "two" -> 2, "two" -> 2))
    val result =
      source.groupByKey[String, Int].collect().map { case (k, vs) => (k, vs.toSeq) }.toMap
    val expected = Map("one" -> Seq(1, 1), "two" -> Seq(2, 2))

    result shouldEqual expected
  }

  it should "execute a simple groupByKey operation with strings" in {
    ScarletRuntime.get.shuffle.clear() // Clean state for test isolation
    val source = toDataset(Seq("one" -> "one", "one" -> "one", "two" -> "two", "two" -> "two"))
    val result =
      source.groupByKey[String, String].collect().map { case (k, vs) => (k, vs.toSeq) }.toMap
    val expected = Map("one" -> Seq("one", "one"), "two" -> Seq("two", "two"))

    result shouldEqual expected
  }

  it should "execute a simple groupByKey with sum" in {
    ScarletRuntime.get.shuffle.clear() // Clean state for test isolation
    val source = toDataset(Seq(1 -> 1, 1 -> 1, 2 -> 2, 2 -> 2))
    val result =
      source.groupByKey[Int, Int].mapValues((values: Iterable[Int]) => values.sum).collect().toMap
    val expected = Map(1 -> 2, 2 -> 4)

    result shouldEqual expected
  }
}
