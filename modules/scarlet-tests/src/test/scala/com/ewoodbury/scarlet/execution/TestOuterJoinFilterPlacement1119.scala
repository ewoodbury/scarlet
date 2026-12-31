package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1119: `RIGHT` and `FULL OUTER JOIN` with the same predicate in `ON` versus `WHERE`,
 * predicates on the preserved and the null-extended side, `IS NULL` on the null-extended side, and
 * aggregates over the result. `SqlFrom.step` refuses every `RIGHT`/`FULL` join with
 * `JOIN is not supported`, so the placement differences are pinned with `refused` and DuckDB's
 * answers recorded in each test. The empty-side forms that go through `LEFT JOIN` run through
 * [[SqlQueryCheck.agreePaths]]; they project only one side's join key, since projecting both keys
 * crashes in `WidePack` (see 1065).
 */
final class TestOuterJoinFilterPlacement1119 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val tables: Map[String, Dataset[Row]] = Map(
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
    "empty" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts("k", Array.emptyIntArray, Array.emptyBooleanArray),
        WideInput.nullableInts("p", Array.emptyIntArray, Array.emptyBooleanArray),
      ),
      1,
    ),
  )

  private def refusedJoin(sql: String): Unit = refused(sql, "JOIN is not supported", tables)

  "a right join" should "stay refused: DuckDB returns 6 matched and 2 null-extended rows" in {
    refusedJoin(
      "select a.k as ak, a.v as v, b.k as bk, b.p as p from a right join b on a.k = b.k order by 4 asc, 2 asc nulls last",
    )
  }

  "an ON filter on the preserved side" should "stay refused: DuckDB keeps failing right rows null-extended" in {
    refusedJoin(
      "select a.k as ak, a.v as v, b.k as bk, b.p as p from a right join b on a.k = b.k and b.p > 150 order by 4 asc, 2 asc nulls last",
    )
  }

  "the same filter in WHERE" should "stay refused: DuckDB drops failing right rows (2 rows)" in {
    refusedJoin(
      "select a.k as ak, a.v as v, b.k as bk, b.p as p from a right join b on a.k = b.k where b.p > 150 order by 4 asc, 2 asc nulls last",
    )
  }

  "an ON filter on the null-extended side" should "stay refused: DuckDB keeps unmatched right rows (4 rows)" in {
    refusedJoin(
      "select a.k as ak, a.v as v, b.k as bk, b.p as p from a right join b on a.k = b.k and a.v > 15 order by 4 asc, 2 asc nulls last",
    )
  }

  "the same filter in WHERE" should "stay refused: DuckDB drops failing and null-extended rows (2 rows)" in {
    refusedJoin(
      "select a.k as ak, a.v as v, b.k as bk, b.p as p from a right join b on a.k = b.k where a.v > 15 order by 4 asc, 2 asc nulls last",
    )
  }

  "IS NULL on the null-extended side" should "stay refused: DuckDB returns the 2 anti-join rows" in {
    refusedJoin(
      "select a.k as ak, a.v as v, b.k as bk, b.p as p from a right join b on a.k = b.k where a.k is null order by 4 asc",
    )
  }

  "IS NULL on the preserved side" should "stay refused: DuckDB returns no rows" in {
    refusedJoin(
      "select a.k as ak, a.v as v, b.k as bk, b.p as p from a right join b on a.k = b.k where b.p is null order by 4 asc",
    )
  }

  "a full join" should "stay refused: DuckDB returns 4 matched and 5 null-extended rows" in {
    refusedJoin(
      "select a.k as ak, a.v as v, b.k as bk, b.p as p from a full join b on a.k = b.k order by 1 asc nulls last, 2 asc nulls last, 4 asc nulls last",
    )
  }

  "an ON filter on the null-extended side" should "stay refused: DuckDB null-extends failing left rows (8 rows)" in {
    refusedJoin(
      "select a.k as ak, a.v as v, b.k as bk, b.p as p from a full join b on a.k = b.k and a.v > 15 order by 1 asc nulls last, 2 asc nulls last, 4 asc nulls last",
    )
  }

  "the same filter in WHERE" should "stay refused: DuckDB keeps passing null-extended rows (5 rows)" in {
    refusedJoin(
      "select a.k as ak, a.v as v, b.k as bk, b.p as p from a full join b on a.k = b.k where a.v > 15 order by 1 asc nulls last, 2 asc nulls last, 4 asc nulls last",
    )
  }

  "counts over a right join" should "stay refused: DuckDB returns (1, 4), (4, 1), (null, 1)" in {
    refusedJoin(
      "select b.k, count(*) from a right join b on a.k = b.k group by b.k order by 1 asc nulls last",
    )
  }

  "counts over a right join with HAVING" should "stay refused: DuckDB returns (1, 4)" in {
    refusedJoin(
      "select b.k, count(*) from a right join b on a.k = b.k group by b.k having count(*) > 1 order by 1 asc nulls last",
    )
  }

  "a left join with an empty right side" should "keep every left row" in {
    agreePaths(
      "select a.k as ak, a.v as v, empty.p as p from a left join empty on a.k = empty.k order by 1 asc nulls last, 2 asc",
      List(
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Null),
        Vector(Cell.Int32(1), Cell.Int32(50), Cell.Null),
        Vector(Cell.Int32(2), Cell.Int32(20), Cell.Null),
        Vector(Cell.Int32(3), Cell.Int32(40), Cell.Null),
        Vector(Cell.Null, Cell.Int32(30), Cell.Null),
      ),
      tables,
    )
  }

  "a right join with an empty left side" should "stay refused: DuckDB returns all 4 right rows" in {
    refusedJoin(
      "select empty.k as ak, empty.p as v, b.k as bk, b.p as p from empty right join b on empty.k = b.k order by 4 asc",
    )
  }

  "a full join with an empty right side" should "stay refused: DuckDB returns all 5 left rows" in {
    refusedJoin(
      "select a.k as ak, empty.k as bk from a full join empty on a.k = empty.k order by 1 asc nulls last, 2 asc nulls last",
    )
  }
