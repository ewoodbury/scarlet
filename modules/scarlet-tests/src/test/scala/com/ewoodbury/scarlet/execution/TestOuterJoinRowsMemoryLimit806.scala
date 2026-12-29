package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.{MemoryLimitExceededException, QueryOptions}

/**
 * Assignment 806: `OuterJoinRows.emit` checks its two grouped outer-join maps against
 * `QueryOptions.current.memoryLimitBytes` on the task thread. The query `MemoryAccount` is not
 * visible on a task thread, so the bound is enforced against the options here and is not shared
 * with the query account. A 1-byte limit refuses a non-empty working set, a generous limit and no
 * limit keep today's rows, and an empty input estimates zero and succeeds under any limit. Null
 * keys keep today's behavior: they never match and are emitted once, unmatched, on the preserved
 * side.
 */
@SuppressWarnings(Array("org.wartremover.warts.Null"))
class TestOuterJoinRowsMemoryLimit806 extends AnyFlatSpec with Matchers:

  private val tiny = QueryOptions(memoryLimitBytes = Some(1L))
  private val generous = QueryOptions(memoryLimitBytes = Some(1L << 40))

  private val left: Seq[(Int, String)] = Seq((1, "a"), (2, "b"), (2, "c"))
  private val right: Seq[(Int, String)] = Seq((1, "x"), (2, "y"), (3, "z"))
  private val leftNulls: Seq[(java.lang.Integer, String)] =
    Seq((1, "a"), (2, "b"), (2, "c"), (null, "n"))
  private val rightNulls: Seq[(java.lang.Integer, String)] =
    Seq((1, "x"), (2, "y"), (3, "z"), (null, "q"))

  private def leftJoin(
      data: Seq[(Int, String)],
      other: Seq[(Int, String)],
  ): Vector[(Int, (String, Option[String]))] =
    Task
      .createShuffleHashLeftOuterJoinTask(data, other)
      .run()
      .data
      .toVector
      .sortBy { case (key, (l, _)) => (key, l) }

  private def rightJoin(
      data: Seq[(Int, String)],
      other: Seq[(Int, String)],
  ): Vector[(Int, (Option[String], String))] =
    Task
      .createShuffleHashRightOuterJoinTask(data, other)
      .run()
      .data
      .toVector
      .sortBy { case (key, (_, r)) => (key, r) }

  private def fullJoin(
      data: Seq[(Int, String)],
      other: Seq[(Int, String)],
  ): Vector[(Int, (Option[String], Option[String]))] =
    Task
      .createShuffleHashFullOuterJoinTask(data, other)
      .run()
      .data
      .toVector
      .sortBy { case (key, (l, r)) => (key, l.getOrElse(""), r.getOrElse("")) }

  private val leftExpected: Vector[(Int, (String, Option[String]))] = Vector(
    (1, ("a", Some("x"))),
    (2, ("b", Some("y"))),
    (2, ("c", Some("y"))),
  )
  private val rightExpected: Vector[(Int, (Option[String], String))] = Vector(
    (1, (Some("a"), "x")),
    (2, (Some("b"), "y")),
    (2, (Some("c"), "y")),
    (3, (None, "z")),
  )
  private val fullExpected: Vector[(Int, (Option[String], Option[String]))] = Vector(
    (1, (Some("a"), Some("x"))),
    (2, (Some("b"), Some("y"))),
    (2, (Some("c"), Some("y"))),
    (3, (None, Some("z"))),
  )

  "left outer join under a tiny memory limit" should "fail with MemoryLimitExceededException" in {
    intercept[MemoryLimitExceededException] {
      QueryOptions.using(tiny)(leftJoin(left, right))
    }
  }

  it should "match the unlimited result with no limit and with a generous limit" in {
    leftJoin(left, right) shouldBe leftExpected
    QueryOptions.using(generous)(leftJoin(left, right)) shouldBe leftExpected
  }

  "right outer join under a tiny memory limit" should "fail with MemoryLimitExceededException" in {
    intercept[MemoryLimitExceededException] {
      QueryOptions.using(tiny)(rightJoin(left, right))
    }
  }

  it should "match the unlimited result with no limit and with a generous limit" in {
    rightJoin(left, right) shouldBe rightExpected
    QueryOptions.using(generous)(rightJoin(left, right)) shouldBe rightExpected
  }

  "full outer join under a tiny memory limit" should "fail with MemoryLimitExceededException" in {
    intercept[MemoryLimitExceededException] {
      QueryOptions.using(tiny)(fullJoin(left, right))
    }
  }

  it should "match the unlimited result with no limit and with a generous limit" in {
    fullJoin(left, right) shouldBe fullExpected
    QueryOptions.using(generous)(fullJoin(left, right)) shouldBe fullExpected
  }

  "empty inputs" should "succeed under a 1-byte limit" in {
    QueryOptions.using(tiny)(leftJoin(Seq.empty[(Int, String)], Seq.empty)) shouldBe
      Vector.empty[(Int, (String, Option[String]))]
    QueryOptions.using(tiny)(rightJoin(Seq.empty[(Int, String)], Seq.empty)) shouldBe
      Vector.empty[(Int, (Option[String], String))]
    QueryOptions.using(tiny)(fullJoin(Seq.empty[(Int, String)], Seq.empty)) shouldBe
      Vector.empty[(Int, (Option[String], Option[String]))]
  }

  "null keys" should "never match, keeping today's behavior" in {
    Task
      .createShuffleHashLeftOuterJoinTask(leftNulls, rightNulls)
      .run()
      .data
      .toVector
      .sortBy { case (key, (l, _)) => (key == null, String.valueOf(key), l) } shouldBe Vector(
      (java.lang.Integer.valueOf(1), ("a", Some("x"))),
      (java.lang.Integer.valueOf(2), ("b", Some("y"))),
      (java.lang.Integer.valueOf(2), ("c", Some("y"))),
      (null, ("n", None)),
    )
    Task
      .createShuffleHashRightOuterJoinTask(leftNulls, rightNulls)
      .run()
      .data
      .toVector
      .sortBy { case (key, (_, r)) => (key == null, String.valueOf(key), r) } shouldBe Vector(
      (java.lang.Integer.valueOf(1), (Some("a"), "x")),
      (java.lang.Integer.valueOf(2), (Some("b"), "y")),
      (java.lang.Integer.valueOf(2), (Some("c"), "y")),
      (java.lang.Integer.valueOf(3), (None, "z")),
      (null, (None, "q")),
    )
    Task
      .createShuffleHashFullOuterJoinTask(leftNulls, rightNulls)
      .run()
      .data
      .toVector
      .sortBy { case (key, (l, r)) =>
        (key == null, String.valueOf(key), l.getOrElse(""), r.getOrElse(""))
      } shouldBe Vector(
      (java.lang.Integer.valueOf(1), (Some("a"), Some("x"))),
      (java.lang.Integer.valueOf(2), (Some("b"), Some("y"))),
      (java.lang.Integer.valueOf(2), (Some("c"), Some("y"))),
      (java.lang.Integer.valueOf(3), (None, Some("z"))),
      (null, (None, Some("q"))),
      (null, (Some("n"), None)),
    )
  }
