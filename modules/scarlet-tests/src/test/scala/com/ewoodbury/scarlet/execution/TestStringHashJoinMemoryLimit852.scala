package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.columnar.internal.StringHashJoin.StringJoinInput
import com.ewoodbury.scarlet.core.*

/**
 * Assignment 852: `StringHashJoin.inner` bounds its build table against
 * `QueryOptions.current.memoryLimitBytes` before partitioning. A 1-byte limit refuses non-empty
 * dense and selected inputs; a generous limit and no limit return the same join rows; an empty
 * build or probe side succeeds under a 1-byte limit.
 */
class TestStringHashJoinMemoryLimit852 extends AnyFlatSpec with Matchers:

  private val tiny = QueryOptions(memoryLimitBytes = Some(1L))
  private val generous = QueryOptions(memoryLimitBytes = Some(1L << 40))

  private val build = BatchCodec.stringIntPairs(Seq("b" -> 1, "a" -> 2, "a" -> 3))
  private val probe = BatchCodec.stringIntPairs(Seq("a" -> 10, "z" -> 7, "b" -> 20))

  private def denseJoin: Vector[ColumnBatch] =
    StringHashJoin.inner(Vector(build), Vector(probe), partitions = 1, parallelism = 1)

  private def selectedJoin: Vector[ColumnBatch] =
    StringHashJoin.inner(
      StringJoinInput.Selected(Vector(Selected(build, Array(0, 1, 2), 3))),
      StringJoinInput.Selected(Vector(Selected(probe, Array(0, 1, 2), 3))),
      numPartitions = 1,
      parallelism = 1,
    )

  private def decoded(parts: Vector[ColumnBatch]): Set[(String, (Int, Int))] =
    parts.flatMap(BatchCodec.decodeStringJoin).toSet

  private val expected = Set(
    ("a", (2, 10)),
    ("a", (3, 10)),
    ("b", (1, 20)),
  )

  "dense" should "return the same join rows under a generous limit and with no limit" in {
    decoded(denseJoin) shouldBe expected
    decoded(QueryOptions.using(generous)(denseJoin)) shouldBe expected
  }

  it should "refuse a 1-byte limit" in {
    an[MemoryLimitExceededException] should be thrownBy QueryOptions.using(tiny)(denseJoin)
  }

  "selected" should "return the same join rows under a generous limit and with no limit" in {
    decoded(selectedJoin) shouldBe expected
    decoded(QueryOptions.using(generous)(selectedJoin)) shouldBe expected
  }

  it should "refuse a 1-byte limit" in {
    an[MemoryLimitExceededException] should be thrownBy QueryOptions.using(tiny)(selectedJoin)
  }

  "empty build or probe side" should "succeed under a 1-byte limit" in {
    QueryOptions
      .using(tiny)(
        StringHashJoin.inner(Vector.empty, Vector(probe), partitions = 2, parallelism = 1),
      )
      .map(_.length)
      .sum shouldBe 0
    QueryOptions
      .using(tiny)(
        StringHashJoin.inner(Vector(build), Vector.empty, partitions = 2, parallelism = 1),
      )
      .map(_.length)
      .sum shouldBe 0
    QueryOptions
      .using(tiny)(
        StringHashJoin.inner(
          StringJoinInput.Selected(Vector(Selected(build, Array(0, 1, 2), 0))),
          StringJoinInput.Dense(Vector(probe)),
          numPartitions = 2,
          parallelism = 1,
        ),
      )
      .map(_.length)
      .sum shouldBe 0
    QueryOptions
      .using(tiny)(
        StringHashJoin.inner(
          StringJoinInput.Dense(Vector(build)),
          StringJoinInput.Selected(Vector(Selected(probe, Array(0, 1, 2), 0))),
          numPartitions = 2,
          parallelism = 1,
        ),
      )
      .map(_.length)
      .sum shouldBe 0
  }
