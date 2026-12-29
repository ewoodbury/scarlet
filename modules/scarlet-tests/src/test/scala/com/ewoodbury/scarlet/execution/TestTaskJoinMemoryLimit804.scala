package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.{MemoryLimitExceededException, QueryOptions}

/**
 * Assignment 804: the row-path join and cogroup tasks in `Task` check their grouped-map and
 * sorted-copy working sets against `QueryOptions.current.memoryLimitBytes` on the task thread. The
 * query `MemoryAccount` is not visible on a task thread, so the bound is enforced against the
 * options here and is not shared with the query account. A 1-byte limit refuses a non-empty
 * working set, a generous limit and no limit keep today's rows, and an empty input estimates zero
 * and succeeds under any limit. Null keys keep today's behavior: dropped, never matched.
 */
@SuppressWarnings(Array("org.wartremover.warts.Null", "org.wartremover.warts.ToString"))
class TestTaskJoinMemoryLimit804 extends AnyFlatSpec with Matchers:

  private val tiny = QueryOptions(memoryLimitBytes = Some(1L))
  private val generous = QueryOptions(memoryLimitBytes = Some(1L << 40))

  private val left: Seq[(Int, String)] = Seq((1, "a"), (2, "b"), (2, "c"))
  private val right: Seq[(Int, String)] = Seq((1, "x"), (2, "y"), (3, "z"))

  private def cogroup[K](
      data: Seq[(K, String)],
      other: Seq[(K, String)],
  ): Vector[(K, (Vector[String], Vector[String]))] =
    Task
      .createCogroupTask(data, other)
      .run()
      .data
      .toVector
      .map { case (key, (l, r)) => (key, (l.toVector.sorted, r.toVector.sorted)) }
      .sortBy(_._1.toString)

  private def shuffleJoin[K](
      data: Seq[(K, String)],
      other: Seq[(K, String)],
  ): Vector[(K, (String, String))] =
    new Task.ShuffleHashJoinTask(data, other).run().data.toVector.sortBy { case (key, (l, r)) =>
      (key.toString, l, r)
    }

  private def sortMergeJoin[K](data: Seq[(K, String)], other: Seq[(K, String)])(using
      Ordering[K],
  ): Vector[(K, (String, String))] =
    new Task.SortMergeJoinTask(data, other).run().data.toVector.sortBy { case (key, (l, r)) =>
      (key.toString, l, r)
    }

  private val cogroupExpected: Vector[(Int, (Vector[String], Vector[String]))] = Vector(
    (1, (Vector("a"), Vector("x"))),
    (2, (Vector("b", "c"), Vector("y"))),
    (3, (Vector.empty[String], Vector("z"))),
  )

  private val joinExpected: Vector[(Int, (String, String))] =
    Vector((1, ("a", "x")), (2, ("b", "y")), (2, ("c", "y")))

  "cogroup under a tiny memory limit" should "fail with MemoryLimitExceededException" in {
    intercept[MemoryLimitExceededException] {
      QueryOptions.using(tiny)(cogroup(left, right))
    }
  }

  it should "match the unlimited result with no limit and with a generous limit" in {
    cogroup(left, right) shouldBe cogroupExpected
    QueryOptions.using(generous)(cogroup(left, right)) shouldBe cogroupExpected
  }

  "shuffle-hash inner join under a tiny memory limit" should
    "fail with MemoryLimitExceededException" in {
      intercept[MemoryLimitExceededException] {
        QueryOptions.using(tiny)(shuffleJoin(left, right))
      }
    }

  it should "match the unlimited result with no limit and with a generous limit" in {
    shuffleJoin(left, right) shouldBe joinExpected
    QueryOptions.using(generous)(shuffleJoin(left, right)) shouldBe joinExpected
  }

  "sort-merge inner join under a tiny memory limit" should
    "fail with MemoryLimitExceededException" in {
      intercept[MemoryLimitExceededException] {
        QueryOptions.using(tiny)(sortMergeJoin(left, right))
      }
    }

  it should "match the unlimited result with no limit and with a generous limit" in {
    sortMergeJoin(left, right) shouldBe joinExpected
    QueryOptions.using(generous)(sortMergeJoin(left, right)) shouldBe joinExpected
  }

  "empty inputs" should "succeed under a 1-byte limit" in {
    QueryOptions.using(tiny)(cogroup(Seq.empty[(Int, String)], Seq.empty)) shouldBe
      Vector.empty[(Int, (Vector[String], Vector[String]))]
    QueryOptions.using(tiny)(shuffleJoin(Seq.empty[(Int, String)], Seq.empty)) shouldBe
      Vector.empty[(Int, (String, String))]
    QueryOptions.using(tiny)(sortMergeJoin(Seq.empty[(Int, String)], Seq.empty)) shouldBe
      Vector.empty[(Int, (String, String))]
  }

  "null keys" should "never match, keeping today's behavior" in {
    val onlyNullsInt: Seq[(java.lang.Integer, String)] = Seq((null, "n"), (null, "q"))
    cogroup(onlyNullsInt, onlyNullsInt) shouldBe
      Vector.empty[(java.lang.Integer, (Vector[String], Vector[String]))]
    shuffleJoin(onlyNullsInt, onlyNullsInt) shouldBe
      Vector.empty[(java.lang.Integer, (String, String))]
    val integerOrdering: Ordering[java.lang.Integer] =
      Ordering.fromLessThan((a, b) => a.compareTo(b) < 0)
    sortMergeJoin(onlyNullsInt, onlyNullsInt)(using integerOrdering) shouldBe
      Vector.empty[(java.lang.Integer, (String, String))]
  }
