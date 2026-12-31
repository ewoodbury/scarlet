package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1100: `ORDER BY` on INTEGER, BIGINT and DOUBLE columns and on expressions mixing them
 * (implicit widening, `CAST`), with negatives, values near type limits, `NULL`s and `LIMIT`. Every
 * key carries a secondary `id` key so each order is fully determined. Every query runs through
 * [[SqlQueryCheck.agreePaths]] (optimize on and off, the row path, and the DuckDB oracle) except
 * NaN/`+Infinity` rows, which `SqlQueryCheck`'s numeric comparison cannot represent and are pinned
 * pending with DuckDB's order recorded.
 */
final class TestOrderByMixedTypes1100 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val m: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 2, 3, 4, 5, 6, 7, 8, 9, 10)),
      WideInput.nullableInts(
        "i",
        Array(3, -1, 2, 0, 5, 1, -2, 4, 0, 3),
        Array(true, true, true, true, true, true, true, true, false, true),
      ),
      WideInput.longs("l", Array(3L, -1L, 2L, 0L, 5L, 1L, -2L, 4L, 9007199254740993L, 3L)),
      WideInput.nullableDoubles(
        "d",
        Array(3.5, -1.5, 2.5, 0.5, 5.5, 1.5, -2.5, 4.5, 0.0, 3.5),
        Array(true, true, true, true, true, true, true, true, false, true),
      ),
    ),
    2,
  )

  private val n: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 2, 3, 4, 5, 6)),
      WideInput.nullableDoubles(
        "x",
        Array(1.0, Double.NaN, 2.0, Double.PositiveInfinity, -1.0, 0.0),
        Array(true, true, true, true, true, false),
      ),
    ),
    2,
  )

  private val tables: Map[String, Dataset[Row]] = Map("m" -> m, "n" -> n)

  private def pairs(values: (Int, Cell)*): List[Vector[Cell]] =
    values.toList.map { case (id, key) => Vector(Cell.Int32(id), key) }

  "an int key ascending" should "sort negatives first, null last" in {
    agreePaths(
      "select id, i from m order by i asc nulls last, id asc",
      pairs(
        (7, Cell.Int32(-2)),
        (2, Cell.Int32(-1)),
        (4, Cell.Int32(0)),
        (6, Cell.Int32(1)),
        (3, Cell.Int32(2)),
        (1, Cell.Int32(3)),
        (10, Cell.Int32(3)),
        (8, Cell.Int32(4)),
        (5, Cell.Int32(5)),
        (9, Cell.Null),
      ),
      tables,
    )
  }

  "an int key descending" should "keep nulls last" in {
    agreePaths(
      "select id, i from m order by i desc nulls last, id asc",
      pairs(
        (5, Cell.Int32(5)),
        (8, Cell.Int32(4)),
        (1, Cell.Int32(3)),
        (10, Cell.Int32(3)),
        (3, Cell.Int32(2)),
        (6, Cell.Int32(1)),
        (4, Cell.Int32(0)),
        (2, Cell.Int32(-1)),
        (7, Cell.Int32(-2)),
        (9, Cell.Null),
      ),
      tables,
    )
  }

  "a long key" should "place the value above 2^53 last" in {
    agreePaths(
      "select id, l from m order by l asc nulls last, id asc",
      pairs(
        (7, Cell.Int64(-2L)),
        (2, Cell.Int64(-1L)),
        (4, Cell.Int64(0L)),
        (6, Cell.Int64(1L)),
        (3, Cell.Int64(2L)),
        (1, Cell.Int64(3L)),
        (10, Cell.Int64(3L)),
        (8, Cell.Int64(4L)),
        (5, Cell.Int64(5L)),
        (9, Cell.Int64(9007199254740993L)),
      ),
      tables,
    )
  }

  "a double key" should "sort fractions with null last" in {
    agreePaths(
      "select id, d from m order by d asc nulls last, id asc",
      pairs(
        (7, Cell.Float64(-2.5)),
        (2, Cell.Float64(-1.5)),
        (4, Cell.Float64(0.5)),
        (6, Cell.Float64(1.5)),
        (3, Cell.Float64(2.5)),
        (1, Cell.Float64(3.5)),
        (10, Cell.Float64(3.5)),
        (8, Cell.Float64(4.5)),
        (5, Cell.Float64(5.5)),
        (9, Cell.Null),
      ),
      tables,
    )
  }

  "an int plus a double literal" should "widen to double" in {
    agreePaths(
      "select id, i from m order by i + 0.5 asc nulls last, id asc",
      pairs(
        (7, Cell.Int32(-2)),
        (2, Cell.Int32(-1)),
        (4, Cell.Int32(0)),
        (6, Cell.Int32(1)),
        (3, Cell.Int32(2)),
        (1, Cell.Int32(3)),
        (10, Cell.Int32(3)),
        (8, Cell.Int32(4)),
        (5, Cell.Int32(5)),
        (9, Cell.Null),
      ),
      tables,
    )
  }

  "a long plus an int" should "widen to long" in {
    agreePaths(
      "select id, l from m order by l + i asc nulls last, id asc",
      pairs(
        (7, Cell.Int64(-2L)),
        (2, Cell.Int64(-1L)),
        (4, Cell.Int64(0L)),
        (6, Cell.Int64(1L)),
        (3, Cell.Int64(2L)),
        (1, Cell.Int64(3L)),
        (10, Cell.Int64(3L)),
        (8, Cell.Int64(4L)),
        (5, Cell.Int64(5L)),
        (9, Cell.Int64(9007199254740993L)),
      ),
      tables,
    )
  }

  "a cast to bigint" should "keep the int order, null last" in {
    agreePaths(
      "select id, i from m order by cast(i as bigint) asc nulls last, id asc",
      pairs(
        (7, Cell.Int32(-2)),
        (2, Cell.Int32(-1)),
        (4, Cell.Int32(0)),
        (6, Cell.Int32(1)),
        (3, Cell.Int32(2)),
        (1, Cell.Int32(3)),
        (10, Cell.Int32(3)),
        (8, Cell.Int32(4)),
        (5, Cell.Int32(5)),
        (9, Cell.Null),
      ),
      tables,
    )
  }

  "a cast to double" should "keep the int order" in {
    agreePaths(
      "select id, i from m order by cast(i as double) asc nulls last, id asc",
      pairs(
        (7, Cell.Int32(-2)),
        (2, Cell.Int32(-1)),
        (4, Cell.Int32(0)),
        (6, Cell.Int32(1)),
        (3, Cell.Int32(2)),
        (1, Cell.Int32(3)),
        (10, Cell.Int32(3)),
        (8, Cell.Int32(4)),
        (5, Cell.Int32(5)),
        (9, Cell.Null),
      ),
      tables,
    )
  }

  "a cast of a long to double" should "keep the long order" in {
    agreePaths(
      "select id, l from m order by cast(l as double) asc nulls last, id asc",
      pairs(
        (7, Cell.Int64(-2L)),
        (2, Cell.Int64(-1L)),
        (4, Cell.Int64(0L)),
        (6, Cell.Int64(1L)),
        (3, Cell.Int64(2L)),
        (1, Cell.Int64(3L)),
        (10, Cell.Int64(3L)),
        (8, Cell.Int64(4L)),
        (5, Cell.Int64(5L)),
        (9, Cell.Int64(9007199254740993L)),
      ),
      tables,
    )
  }

  "a double minus a literal" should "shift the order" in {
    agreePaths(
      "select id, d from m order by d - 0.5 asc nulls last, id asc",
      pairs(
        (7, Cell.Float64(-2.5)),
        (2, Cell.Float64(-1.5)),
        (4, Cell.Float64(0.5)),
        (6, Cell.Float64(1.5)),
        (3, Cell.Float64(2.5)),
        (1, Cell.Float64(3.5)),
        (10, Cell.Float64(3.5)),
        (8, Cell.Float64(4.5)),
        (5, Cell.Float64(5.5)),
        (9, Cell.Null),
      ),
      tables,
    )
  }

  "a negated int key" should "reverse the sign order" in {
    agreePaths(
      "select id, i from m order by -i asc nulls last, id asc",
      pairs(
        (5, Cell.Int32(5)),
        (8, Cell.Int32(4)),
        (1, Cell.Int32(3)),
        (10, Cell.Int32(3)),
        (3, Cell.Int32(2)),
        (6, Cell.Int32(1)),
        (4, Cell.Int32(0)),
        (2, Cell.Int32(-1)),
        (7, Cell.Int32(-2)),
        (9, Cell.Null),
      ),
      tables,
    )
  }

  "a limit" should "keep the first rows of the order" in {
    agreePaths(
      "select id, i from m order by i asc nulls last, id asc limit 3",
      pairs((7, Cell.Int32(-2)), (2, Cell.Int32(-1)), (4, Cell.Int32(0))),
      tables,
    )
    agreePaths(
      "select id, i from m order by i asc nulls last, id asc limit 3 offset 2",
      pairs((4, Cell.Int32(0)), (6, Cell.Int32(1)), (3, Cell.Int32(2))),
      tables,
    )
    agreePaths(
      "select id, i from m order by i desc nulls last, id asc limit 4",
      pairs((5, Cell.Int32(5)), (8, Cell.Int32(4)), (1, Cell.Int32(3)), (10, Cell.Int32(3))),
      tables,
    )
  }

  "an empty filter" should "keep no rows" in {
    agreePaths(
      "select id, i from m where i > 1000 order by i asc nulls last, id asc",
      List.empty[Vector[Cell]],
      tables,
    )
  }

  "an abs key" should "stay refused by name: a function in the order key" in {
    // DuckDB returns ids 4, 2, 6, 3, 7, 1, 10, 8, 5, 9. SqlFinish.sortKey takes no function
    // key.
    refused(
      "select id, i from m order by abs(i) asc nulls last, id asc",
      "ORDER BY is not supported",
      tables,
    )
  }

  // DuckDB ascending (NULLS LAST): -1.0, 1.0, 2.0, +Infinity, NaN, NULL.
  "a nan key ascending" should "sort nan above infinity" in {
    agreeSpecialPaths(
      "select id, x from n order by x asc",
      List(
        Vector(Cell.Int32(5), Cell.Float64(-1.0)),
        Vector(Cell.Int32(1), Cell.Float64(1.0)),
        Vector(Cell.Int32(3), Cell.Float64(2.0)),
        Vector(Cell.Int32(4), Cell.Float64(Double.PositiveInfinity)),
        Vector(Cell.Int32(2), Cell.Float64(Double.NaN)),
        Vector(Cell.Int32(6), Cell.Null),
      ),
      tables,
    )
  }

  // DuckDB descending (NULLS LAST): NaN, +Infinity, 2.0, 1.0, -1.0, NULL.
  "a nan key descending" should "sort nan first" in {
    agreeSpecialPaths(
      "select id, x from n order by x desc",
      List(
        Vector(Cell.Int32(2), Cell.Float64(Double.NaN)),
        Vector(Cell.Int32(4), Cell.Float64(Double.PositiveInfinity)),
        Vector(Cell.Int32(3), Cell.Float64(2.0)),
        Vector(Cell.Int32(1), Cell.Float64(1.0)),
        Vector(Cell.Int32(5), Cell.Float64(-1.0)),
        Vector(Cell.Int32(6), Cell.Null),
      ),
      tables,
    )
  }
