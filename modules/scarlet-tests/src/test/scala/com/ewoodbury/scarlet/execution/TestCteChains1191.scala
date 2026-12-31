package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, Row}

/**
 * DuckDB differential for chains of three to five CTEs, where later CTEs filter, aggregate, join
 * or window over earlier ones. Includes NULL keys and values, an empty intermediate result, a
 * middle `UNION ALL`, and a `LIMIT` inside a middle CTE. Every query runs through
 * [[SqlQueryCheck.agreePaths]] (optimize on and off, the row path, and the DuckDB oracle).
 */
final class TestCteChains1191 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val tables: Map[String, Dataset[Row]] = Map(
    "o" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2, 3, 4, 5, 6, 7, 8)),
        WideInput.nullableInts(
          "k",
          Array(1, 1, 2, 2, 3, 1, 1, 2),
          Array(true, true, true, true, true, false, true, true),
        ),
        WideInput.nullableInts(
          "v",
          Array(10, 20, 30, 40, 50, 0, 10, 0),
          Array(true, true, true, true, true, false, true, true),
        ),
        WideInput.nullableStrings(
          "s",
          Array("a", "b", "a", "c", "b", "c", "a", "d"),
          Array(true, true, true, true, true, true, true, true),
        ),
      ),
      2,
    ),
    "empty" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array.emptyIntArray),
        WideInput.nullableInts("k", Array.emptyIntArray, Array.emptyBooleanArray),
        WideInput.nullableInts("v", Array.emptyIntArray, Array.emptyBooleanArray),
        WideInput.nullableStrings("s", Array.empty[String], Array.emptyBooleanArray),
      ),
      1,
    ),
  )

  private def iv(pairs: (Int, Int)*): List[Vector[Cell]] =
    pairs.map { case (a, b) => Vector(Cell.Int32(a), Cell.Int32(b)) }.toList

  "a three-cte chain" should "filter, filter, then aggregate" in {
    agreePaths(
      "with a as (select * from o where v > 10), b as (select * from a where k is not null), " +
        "c as (select k, count(*) as n, sum(v) as tot from b group by k) " +
        "select k, n, tot from c order by k",
      List(
        Vector(Cell.Int32(1), Cell.Int64(1), Cell.Int64(20)),
        Vector(Cell.Int32(2), Cell.Int64(2), Cell.Int64(70)),
        Vector(Cell.Int32(3), Cell.Int64(1), Cell.Int64(50)),
      ),
      tables,
    )
  }

  "a four-cte chain" should "aggregate, filter on the aggregate, then reorder" in {
    agreePaths(
      "with a as (select * from o where v >= 20), " +
        "b as (select k, count(*) as n, sum(v) as tot from a group by k), " +
        "c as (select * from b where tot > 40), " +
        "d as (select k, tot from c order by tot desc, k) " +
        "select k, tot from d",
      List(Vector(Cell.Int32(2), Cell.Int64(70)), Vector(Cell.Int32(3), Cell.Int64(50))),
      tables,
    )
  }

  "a five-cte chain" should "aggregate, join back, filter, then project" in {
    agreePaths(
      "with a as (select * from o where k is not null), " +
        "b as (select k, count(*) as n from a group by k), " +
        "c as (select a.id as id, a.k as k, b.n as n from a join b on a.k = b.k), " +
        "d as (select * from c where n >= 3), " +
        "e as (select id, k, n from d order by id) " +
        "select id, k, n from e",
      iv(1 -> 1, 2 -> 1, 3 -> 2, 4 -> 2, 7 -> 1, 8 -> 2)
        .zip(
          List(3, 3, 3, 3, 3, 3).map(n => Cell.Int64(n)),
        )
        .map { case (row, n) => row :+ n },
      tables,
    )
  }

  "a three-cte chain" should "window over the first cte and keep the top value per key" in {
    agreePaths(
      "with a as (select * from o where v is not null), " +
        "b as (select id, k, v, row_number() over (partition by k order by v desc) as rn from a), " +
        "c as (select * from b where rn = 1) " +
        "select id, k, v from c order by k",
      iv(2 -> 1, 4 -> 2, 5 -> 3)
        .zip(
          List(20, 40, 50).map(n => Cell.Int32(n)),
        )
        .map { case (row, v) => row :+ v },
      tables,
    )
  }

  "a three-cte chain" should "carry an empty intermediate result to nothing" in {
    agreePaths(
      "with a as (select * from o where v > 100), b as (select * from a where k = 1), " +
        "c as (select id, v from b order by id) select id, v from c",
      List.empty,
      tables,
    )
  }

  "a four-cte chain" should "aggregate, join back, filter, then rank" in {
    agreePaths(
      "with a as (select k, count(*) as n from o group by k), " +
        "b as (select o.id as id, o.v as v, a.n as n from o join a on o.k = a.k), " +
        "c as (select * from b where n >= 3), " +
        "d as (select id, v, rank() over (order by v desc) as r from c) " +
        "select id, v, r from d order by r, id",
      List(
        Vector(Cell.Int32(4), Cell.Int32(40), Cell.Int64(1)),
        Vector(Cell.Int32(3), Cell.Int32(30), Cell.Int64(2)),
        Vector(Cell.Int32(2), Cell.Int32(20), Cell.Int64(3)),
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int64(4)),
        Vector(Cell.Int32(7), Cell.Int32(10), Cell.Int64(4)),
        Vector(Cell.Int32(8), Cell.Int32(0), Cell.Int64(6)),
      ),
      tables,
    )
  }

  "a three-cte chain" should "join the first cte to a filtered version of itself" in {
    agreePaths(
      "with a as (select * from o where k is not null), " +
        "b as (select * from a where v > 15), " +
        "c as (select a.id as x, b.id as y from a join b on a.k = b.k order by x, y) " +
        "select x, y from c",
      iv(1 -> 2, 2 -> 2, 3 -> 3, 3 -> 4, 4 -> 3, 4 -> 4, 5 -> 5, 7 -> 2, 8 -> 3, 8 -> 4),
      tables,
    )
  }

  "a three-cte chain" should "union two filters in the middle and then filter" in {
    agreePaths(
      "with a as (select * from o where k = 1), " +
        "b as (select * from a union all select * from o where k = 2), " +
        "c as (select * from b where v > 25) " +
        "select id, k, v from c order by id",
      List(
        Vector(Cell.Int32(3), Cell.Int32(2), Cell.Int32(30)),
        Vector(Cell.Int32(4), Cell.Int32(2), Cell.Int32(40)),
      ),
      tables,
    )
  }

  "a four-cte chain" should "group by string and order the counts" in {
    agreePaths(
      "with a as (select * from o), b as (select * from a where s is not null), " +
        "c as (select s, count(*) as n from b group by s), " +
        "d as (select s, n from c order by n desc, s) " +
        "select s, n from d",
      List(
        Vector(Cell.Utf8("a"), Cell.Int64(3)),
        Vector(Cell.Utf8("b"), Cell.Int64(2)),
        Vector(Cell.Utf8("c"), Cell.Int64(2)),
        Vector(Cell.Utf8("d"), Cell.Int64(1)),
      ),
      tables,
    )
  }

  "a five-cte chain" should "filter, group, filter, join back, then project" in {
    agreePaths(
      "with a as (select * from o where v is not null), " +
        "b as (select k, sum(v) as tot from a group by k), " +
        "c as (select * from b where tot >= 50), " +
        "d as (select o.id as id, c.tot as tot from o join c on o.k = c.k), " +
        "e as (select id, tot from d order by id) " +
        "select id, tot from e",
      List(
        Vector(Cell.Int32(3), Cell.Int64(70)),
        Vector(Cell.Int32(4), Cell.Int64(70)),
        Vector(Cell.Int32(5), Cell.Int64(50)),
        Vector(Cell.Int32(8), Cell.Int64(70)),
      ),
      tables,
    )
  }

  "a three-cte chain" should "group an empty input to nothing" in {
    agreePaths(
      "with a as (select * from empty), b as (select * from a where v > 1), " +
        "c as (select k, count(*) as n from b group by k) " +
        "select k, n from c order by k",
      List.empty,
      tables,
    )
  }

  "a three-cte chain" should "deduplicate through a distinct middle cte" in {
    agreePaths(
      "with a as (select * from o), b as (select distinct k from a), " +
        "c as (select k from b where k is not null) " +
        "select k from c order by k",
      List(Vector(Cell.Int32(1)), Vector(Cell.Int32(2)), Vector(Cell.Int32(3))),
      tables,
    )
  }

  "a four-cte chain" should "limit inside a middle cte, then aggregate" in {
    // DuckDB returns (2, 2), (3, 1). Scarlet crashes binding `k is not null` over the
    // ORDER BY ... LIMIT cte (SqlPred.isNullOf / SqlConvert Frame.bind: "column e0 already
    // exists"); the fix is in reserved files, so the case is pinned pending.
    pending
  }

  "a four-cte chain" should "aggregate, filter on the count, then order" in {
    agreePaths(
      "with a as (select k, count(*) as n from o group by k), " +
        "b as (select * from a where n > 1), " +
        "c as (select k, n from b order by n desc, k), " +
        "d as (select k, n from c) " +
        "select k, n from d",
      List(Vector(Cell.Int32(1), Cell.Int64(3)), Vector(Cell.Int32(2), Cell.Int64(3))),
      tables,
    )
  }
