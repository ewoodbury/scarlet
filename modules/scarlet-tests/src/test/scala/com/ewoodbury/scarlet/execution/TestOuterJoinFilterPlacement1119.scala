package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1119: `RIGHT` and `FULL OUTER JOIN` with the same predicate in `ON` versus `WHERE`,
 * predicates on the preserved and the null-extended side, `IS NULL` on the null-extended side, and
 * aggregates over the result. A filter in `ON` on the side whose rows all survive is refused with
 * `JOIN is not supported`, and DuckDB's answer is in the name of its test.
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

  private def agree(sql: String): Unit =
    val _ = duckPaths(sql, tables)

  private def refusedJoin(sql: String): Unit = refused(sql, "JOIN is not supported", tables)

  "a right join" should "return 6 matched and 2 null-extended rows" in {
    agree(
      "select a.k as ak, a.v as v, b.k as bk, b.p as p from a right join b on a.k = b.k order by 4 asc, 2 asc nulls last",
    )
  }

  "an ON filter on the preserved side" should "stay refused: DuckDB keeps failing right rows null-extended" in {
    refusedJoin(
      "select a.k as ak, a.v as v, b.k as bk, b.p as p from a right join b on a.k = b.k and b.p > 150 order by 4 asc, 2 asc nulls last",
    )
  }

  "the same filter in WHERE" should "drop failing right rows (2 rows)" in {
    agree(
      "select a.k as ak, a.v as v, b.k as bk, b.p as p from a right join b on a.k = b.k where b.p > 150 order by 4 asc, 2 asc nulls last",
    )
  }

  "an ON filter on the null-extended side" should "keep unmatched right rows (4 rows)" in {
    agree(
      "select a.k as ak, a.v as v, b.k as bk, b.p as p from a right join b on a.k = b.k and a.v > 15 order by 4 asc, 2 asc nulls last",
    )
  }

  "the same filter in WHERE" should "drop failing and null-extended rows (2 rows)" in {
    agree(
      "select a.k as ak, a.v as v, b.k as bk, b.p as p from a right join b on a.k = b.k where a.v > 15 order by 4 asc, 2 asc nulls last",
    )
  }

  "IS NULL on the null-extended side" should "return the 2 anti-join rows" in {
    agree(
      "select a.k as ak, a.v as v, b.k as bk, b.p as p from a right join b on a.k = b.k where a.k is null order by 4 asc",
    )
  }

  "IS NULL on the preserved side" should "return no rows" in {
    agree(
      "select a.k as ak, a.v as v, b.k as bk, b.p as p from a right join b on a.k = b.k where b.p is null order by 4 asc",
    )
  }

  "a full join" should "return 4 matched and 5 null-extended rows" in {
    agree(
      "select a.k as ak, a.v as v, b.k as bk, b.p as p from a full join b on a.k = b.k order by 1 asc nulls last, 2 asc nulls last, 4 asc nulls last",
    )
  }

  "an ON filter on the null-extended side" should "stay refused: DuckDB null-extends failing left rows (8 rows)" in {
    refusedJoin(
      "select a.k as ak, a.v as v, b.k as bk, b.p as p from a full join b on a.k = b.k and a.v > 15 order by 1 asc nulls last, 2 asc nulls last, 4 asc nulls last",
    )
  }

  "the same filter in WHERE" should "keep passing null-extended rows (5 rows)" in {
    agree(
      "select a.k as ak, a.v as v, b.k as bk, b.p as p from a full join b on a.k = b.k where a.v > 15 order by 1 asc nulls last, 2 asc nulls last, 4 asc nulls last",
    )
  }

  "counts over a right join" should "return (1, 4), (4, 1), (null, 1)" in {
    agree(
      "select b.k, count(*) from a right join b on a.k = b.k group by b.k order by 1 asc nulls last",
    )
  }

  "counts over a right join with HAVING" should "return (1, 4)" in {
    agree(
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

  "a right join with an empty left side" should "return all 4 right rows" in {
    agree(
      "select empty.k as ak, empty.p as v, b.k as bk, b.p as p from empty right join b on empty.k = b.k order by 4 asc",
    )
  }

  "a full join with an empty right side" should "return all 5 left rows" in {
    agree(
      "select a.k as ak, empty.k as bk from a full join empty on a.k = empty.k order by 1 asc nulls last, 2 asc nulls last",
    )
  }
