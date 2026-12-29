package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}

/**
 * LEFT JOIN anti-join idioms against the DuckDB oracle through [[SqlQueryCheck.agreePaths]]
 * (optimize on and off, the row path). The `WHERE right.col IS NULL` idiom works on a non-key
 * right column; on the right join key of an unaliased LEFT JOIN it narrows to the probe key and is
 * pinned as pending, with the DuckDB-expected rows in the body. Nulls, empty inputs, and duplicate
 * keys are included.
 */
class TestLeftJoinKeyIsNull982 extends AnyFlatSpec with SqlQueryCheck:

  "the shared path checks" should "restore EngineConfig after a query and after a refusal" in {
    val before = EngineConfig.get
    val _ = agreePaths(
      "select a.k, a.v from a left join b on a.k = b.k where b.p is null order by a.k, a.v",
      List(
        Vector(Cell.Int32(2), Cell.Int32(20)),
        Vector(Cell.Int32(3), Cell.Int32(40)),
        Vector(Cell.Null, Cell.Int32(30)),
      ),
      tables,
    )
    EngineConfig.get shouldBe before
    intercept[org.scalatest.exceptions.TestFailedException] {
      agreePaths("select a.k from a order by a.k", List.empty, tables)
    }
    EngineConfig.get shouldBe before
  }

  "left join" should "answer the anti-join idiom on a non-key right column" in {
    val _ = agreePaths(
      "select a.k, a.v from a left join b on a.k = b.k where b.p is null order by a.k, a.v",
      List(
        Vector(Cell.Int32(2), Cell.Int32(20)),
        Vector(Cell.Int32(3), Cell.Int32(40)),
        Vector(Cell.Null, Cell.Int32(30)),
      ),
      tables,
    )
  }

  "left join" should "answer IS NOT NULL on a non-key right column" in {
    val _ = agreePaths(
      "select a.k, a.v, b.p from a left join b on a.k = b.k where b.p is not null " +
        "order by a.k, a.v, b.p",
      List(
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(100)),
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(200)),
        Vector(Cell.Int32(1), Cell.Int32(50), Cell.Int32(100)),
        Vector(Cell.Int32(1), Cell.Int32(50), Cell.Int32(200)),
      ),
      tables,
    )
  }

  "left join" should "combine IS NULL with OR on a non-key right column" in {
    val _ = agreePaths(
      "select a.k, a.v, b.p from a left join b on a.k = b.k where b.p is null or b.p > 150 " +
        "order by a.k, a.v, b.p",
      List(
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(200)),
        Vector(Cell.Int32(1), Cell.Int32(50), Cell.Int32(200)),
        Vector(Cell.Int32(2), Cell.Int32(20), Cell.Null),
        Vector(Cell.Int32(3), Cell.Int32(40), Cell.Null),
        Vector(Cell.Null, Cell.Int32(30), Cell.Null),
      ),
      tables,
    )
  }

  "left join" should "combine IS NULL with a left-side equality" in {
    val _ = agreePaths(
      "select a.k, a.v from a left join b on a.k = b.k where b.p is null and a.k = 2 " +
        "order by a.k, a.v",
      List(Vector(Cell.Int32(2), Cell.Int32(20))),
      tables,
    )
  }

  "left join" should "order the anti-join rows by a left value descending" in {
    val _ = agreePaths(
      "select a.k, a.v from a left join b on a.k = b.k where b.p is null order by a.v desc",
      List(
        Vector(Cell.Int32(3), Cell.Int32(40)),
        Vector(Cell.Null, Cell.Int32(30)),
        Vector(Cell.Int32(2), Cell.Int32(20)),
      ),
      tables,
    )
  }

  "left join" should "keep every row against an empty right side" in {
    val _ = agreePaths(
      "select a.k, a.v from a left join e on a.k = e.k where e.p is null order by a.k, a.v",
      List(
        Vector(Cell.Int32(1), Cell.Int32(10)),
        Vector(Cell.Int32(1), Cell.Int32(50)),
        Vector(Cell.Int32(2), Cell.Int32(20)),
        Vector(Cell.Int32(3), Cell.Int32(40)),
        Vector(Cell.Null, Cell.Int32(30)),
      ),
      tables,
    )
  }

  "inner join" should "return no rows for IS NULL on a non-key right column" in {
    val _ = agreePaths(
      "select a.k, a.v from a join b on a.k = b.k where b.p is null order by a.k, a.v",
      List.empty,
      tables,
    )
  }

  "left join" should "count the unmatched rows by key" in {
    val _ = agreePaths(
      "select a.k, count(*) from a left join b on a.k = b.k where b.p is null group by 1 " +
        "order by 1",
      List(
        Vector(Cell.Int32(2), Cell.Int64(1)),
        Vector(Cell.Int32(3), Cell.Int64(1)),
        Vector(Cell.Null, Cell.Int64(1)),
      ),
      tables,
    )
  }

  "left join" should "answer IS NOT NULL with OR on a left value" in {
    val _ = agreePaths(
      "select a.k, a.v, b.p from a left join b on a.k = b.k where b.p is not null or a.v > 25 " +
        "order by a.k, a.v, b.p",
      List(
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(100)),
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(200)),
        Vector(Cell.Int32(1), Cell.Int32(50), Cell.Int32(100)),
        Vector(Cell.Int32(1), Cell.Int32(50), Cell.Int32(200)),
        Vector(Cell.Int32(3), Cell.Int32(40), Cell.Null),
        Vector(Cell.Null, Cell.Int32(30), Cell.Null),
      ),
      tables,
    )
  }

  "inner join" should "return no rows for IS NULL on the dropped right key" in {
    // Matched rows have equal, non-null keys on both sides, so narrowing to the probe key
    // happens to agree here.
    val _ = agreePaths(
      "select a.k, a.v from a join b on a.k = b.k where b.k is null order by a.k, a.v",
      List.empty,
      tables,
    )
  }

  "left join" should "answer the anti-join idiom on the right join key" in {
    // Known wrong answer: DuckDB returns (2, 20), (3, 40), (null, 30); Scarlet returns only
    // (null, 30) on every path, because an unaliased join keeps no scopes and `b.k` narrows to
    // the first field with that name, the probe key. The fix needs `SqlFrom` scope bookkeeping
    // (reserved); recorded in the assignment's Results, not refused.
    pending
    val _ = agreePaths(
      "select a.k, a.v from a left join b on a.k = b.k where b.k is null order by a.k, a.v",
      List(
        Vector(Cell.Int32(2), Cell.Int32(20)),
        Vector(Cell.Int32(3), Cell.Int32(40)),
        Vector(Cell.Null, Cell.Int32(30)),
      ),
      tables,
    )
  }

  "left join" should "answer IS NOT NULL on the right join key" in {
    // Same narrowing: DuckDB returns only the matched rows (1, 10), (1, 10), (1, 50), (1, 50);
    // Scarlet keeps every non-null probe key, including the unmatched (2, 20) and (3, 40).
    pending
    val _ = agreePaths(
      "select a.k, a.v, b.p from a left join b on a.k = b.k where b.k is not null " +
        "order by a.k, a.v, b.p",
      List(
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(100)),
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(200)),
        Vector(Cell.Int32(1), Cell.Int32(50), Cell.Int32(100)),
        Vector(Cell.Int32(1), Cell.Int32(50), Cell.Int32(200)),
      ),
      tables,
    )
  }

  "left join" should "answer IS NULL on the right join key in OR" in {
    // Same narrowing through the OR path: DuckDB returns the unmatched rows plus the rows
    // with b.p > 150; Scarlet narrows `b.k` to the probe key and drops the matched rows
    // whose key is non-null but whose p is at most 150.
    pending
    val _ = agreePaths(
      "select a.k, a.v, b.p from a left join b on a.k = b.k where b.k is null or b.p > 150 " +
        "order by a.k, a.v, b.p",
      List(
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(200)),
        Vector(Cell.Int32(1), Cell.Int32(50), Cell.Int32(200)),
        Vector(Cell.Int32(2), Cell.Int32(20), Cell.Null),
        Vector(Cell.Int32(3), Cell.Int32(40), Cell.Null),
        Vector(Cell.Null, Cell.Int32(30), Cell.Null),
      ),
      tables,
    )
  }

  "the right join key with IS NULL under aliases" should "be refused by name" in {
    refused(
      "select x.k, x.v from a x left join b y on x.k = y.k where y.k is null order by x.k, x.v",
      "column k is not in the table",
      tables,
    )
  }

  private def tables: Map[String, Dataset[Row]] =
    Map(
      "a" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.nullableInts("k", Array(1, 2, 0, 3, 1), Array(true, true, false, true, true)),
          WideInput.nullableInts("v", Array(10, 20, 30, 40, 50), Array.fill(5)(true)),
        ),
        1,
      ),
      "b" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.nullableInts("k", Array(1, 1, 0, 4), Array(true, true, false, true)),
          WideInput.nullableInts("p", Array(100, 200, 300, 400), Array.fill(4)(true)),
        ),
        1,
      ),
      "e" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.nullableInts("k", Array.emptyIntArray, Array.emptyBooleanArray),
          WideInput.nullableInts("p", Array.emptyIntArray, Array.emptyBooleanArray),
        ),
        1,
      ),
    )
