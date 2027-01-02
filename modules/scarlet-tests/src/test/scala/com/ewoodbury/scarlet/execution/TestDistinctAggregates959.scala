package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 959: DISTINCT aggregates next to plain aggregates, against the DuckDB oracle. Every
 * query runs through [[SqlQueryCheck.agreePaths]] (optimize on and off, the row path, and the
 * DuckDB oracle). `count(distinct)` mixes freely with `count(*)`, `sum` and `avg` ungrouped, and
 * several distinct counts work per group, including in `HAVING` (assignment 1597).
 * `sum`/`avg(DISTINCT)` are refused by name.
 */
final class TestDistinctAggregates959 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val input: Map[String, Dataset[Row]] = table(2)(
    WideInput.strings("g", Array("x", "x", "x", "x", "y", "y", "y", "y")),
    WideInput.nullableInts(
      "i",
      Array(1, 1, 2, 0, 2, 2, 3, 0),
      Array(true, true, true, false, true, true, true, false),
    ),
    WideInput.nullableLongs(
      "j",
      Array(10L, 20L, 30L, 0L, 40L, 50L, 0L, 60L),
      Array(true, true, true, false, true, true, false, true),
    ),
    WideInput.nullableDecimals(
      "d",
      10,
      2,
      Array(100L, 100L, 250L, 0L, 250L, 300L, 0L, 400L),
      Array(true, true, true, false, true, true, false, true),
    ),
    WideInput.nullableStrings(
      "s",
      Array("a", "a", "b", "x", "b", "c", "x", "c"),
      Array(true, true, true, false, true, true, false, true),
    ),
  )

  private val joined: Map[String, Dataset[Row]] = input + ("u" -> DatasetPlans.ofColumns(
    Vector(WideInput.ints("k", Array(1, 2, 3)), WideInput.ints("w", Array(10, 20, 30))),
    2,
  ))

  "count(distinct)" should "mix with count(*) and sum over int, bigint, text, and decimal" in {
    val _ = agreePaths(
      "select count(distinct i), count(*), sum(j) from t",
      List(Vector(Cell.Int64(3L), Cell.Int64(8L), Cell.Int64(210L))),
      input,
    )
    val _ = agreePaths(
      "select count(distinct i), count(distinct j), sum(j) from t",
      List(Vector(Cell.Int64(3L), Cell.Int64(6L), Cell.Int64(210L))),
      input,
    )
    val _ = agreePaths(
      "select count(distinct s), count(*), sum(j) from t",
      List(Vector(Cell.Int64(3L), Cell.Int64(8L), Cell.Int64(210L))),
      input,
    )
    val _ = agreePaths(
      "select count(distinct d), count(*), sum(j) from t",
      List(Vector(Cell.Int64(4L), Cell.Int64(8L), Cell.Int64(210L))),
      input,
    )
    val _ = agreePaths(
      "select count(distinct i), count(*), sum(j), avg(j) from t",
      List(Vector(Cell.Int64(3L), Cell.Int64(8L), Cell.Int64(210L), Cell.Float64(35.0))),
      input,
    )
    val _ = agreePaths(
      "select count(distinct i + 1), count(*) from t",
      List(Vector(Cell.Int64(3L), Cell.Int64(8L))),
      input,
    )
    val _ = agreePaths(
      "select count(distinct i), count(distinct i) from t",
      List(Vector(Cell.Int64(3L), Cell.Int64(3L))),
      input,
    )
  }

  "count(distinct)" should "skip nulls, including on null-only input" in {
    val _ = agreePaths(
      "select count(distinct i), count(*), sum(j) from t where i is null",
      List(Vector(Cell.Int64(0L), Cell.Int64(2L), Cell.Int64(60L))),
      input,
    )
  }

  "count(distinct)" should "be zero with a null sum on empty input" in {
    val _ = agreePaths(
      "select count(distinct i), count(*), sum(j) from t where i > 9999",
      List(Vector(Cell.Int64(0L), Cell.Int64(0L), Cell.Null)),
      input,
    )
  }

  "count(distinct)" should "count per group alongside count(*) and sum" in {
    val _ = agreePaths(
      "select g, count(distinct i), count(*), sum(j) from t group by g order by g",
      List(
        Vector(Cell.Utf8("x"), Cell.Int64(2L), Cell.Int64(4L), Cell.Int64(60L)),
        Vector(Cell.Utf8("y"), Cell.Int64(2L), Cell.Int64(4L), Cell.Int64(150L)),
      ),
      input,
    )
    val _ = agreePaths(
      "select g, count(distinct s), count(*), sum(j) from t group by g order by g",
      List(
        Vector(Cell.Utf8("x"), Cell.Int64(2L), Cell.Int64(4L), Cell.Int64(60L)),
        Vector(Cell.Utf8("y"), Cell.Int64(2L), Cell.Int64(4L), Cell.Int64(150L)),
      ),
      input,
    )
    val _ = agreePaths(
      "select g, count(distinct d), sum(j) from t group by g order by g",
      List(
        Vector(Cell.Utf8("x"), Cell.Int64(2L), Cell.Int64(60L)),
        Vector(Cell.Utf8("y"), Cell.Int64(3L), Cell.Int64(150L)),
      ),
      input,
    )
    val _ = agreePaths(
      "select g, count(distinct i + 1), sum(j) from t group by g order by g",
      List(
        Vector(Cell.Utf8("x"), Cell.Int64(2L), Cell.Int64(60L)),
        Vector(Cell.Utf8("y"), Cell.Int64(2L), Cell.Int64(150L)),
      ),
      input,
    )
  }

  "count(distinct)" should "be kept by a plain-aggregate HAVING" in {
    val _ = agreePaths(
      "select g, count(distinct i), sum(j) from t group by g having sum(j) > 100 order by g",
      List(Vector(Cell.Utf8("y"), Cell.Int64(2L), Cell.Int64(150L))),
      input,
    )
  }

  "count(distinct)" should "return no groups on empty grouped input, and zero on null-only groups" in {
    val _ = agreePaths(
      "select g, count(distinct i), count(*), sum(j) from t where i > 9999 group by g order by g",
      List.empty[Vector[Cell]],
      input,
    )
    val _ = agreePaths(
      "select g, count(distinct i), count(*), sum(j) from t where i is null group by g order by g",
      List(
        Vector(Cell.Utf8("x"), Cell.Int64(0L), Cell.Int64(1L), Cell.Null),
        Vector(Cell.Utf8("y"), Cell.Int64(0L), Cell.Int64(1L), Cell.Int64(60L)),
      ),
      input,
    )
  }

  "count(distinct)" should "mix with plain aggregates over a join" in {
    val _ = agreePaths(
      "select t.g, count(distinct t.i), count(*), sum(u.w) from t join u on u.k = t.i group by t.g order by t.g",
      List(
        Vector(Cell.Utf8("x"), Cell.Int64(2L), Cell.Int64(3L), Cell.Int64(40L)),
        Vector(Cell.Utf8("y"), Cell.Int64(2L), Cell.Int64(3L), Cell.Int64(70L)),
      ),
      joined,
    )
    val _ = agreePaths(
      "select count(distinct t.i), count(*), sum(u.w), sum(t.j) from t join u on u.k = t.i",
      List(Vector(Cell.Int64(3L), Cell.Int64(6L), Cell.Int64(110L), Cell.Int64(150L))),
      joined,
    )
    val _ = agreePaths(
      "select t.g, count(distinct t.i), count(*), sum(u.w) from t join u on u.k = t.i group by t.g having sum(u.w) > 50 order by t.g",
      List(Vector(Cell.Utf8("y"), Cell.Int64(2L), Cell.Int64(3L), Cell.Int64(70L))),
      joined,
    )
    val _ = agreePaths(
      "select count(distinct t.i), count(*) from t join u on u.k = t.i where t.i > 9999",
      List(Vector(Cell.Int64(0L), Cell.Int64(0L))),
      joined,
    )
  }

  "sum(distinct) and avg(distinct)" should "be refused by name" in {
    refused("select sum(distinct i) from t", "sum(DISTINCT i)", input)
    refused("select avg(distinct i) from t", "avg(DISTINCT i)", input)
    refused("select sum(distinct d) from t", "sum(DISTINCT d)", input)
    refused("select avg(distinct d) from t", "avg(DISTINCT d)", input)
    refused(
      "select sum(distinct i), sum(j) from t group by g order by g",
      "sum(DISTINCT i)",
      input,
    )
    refused(
      "select sum(distinct t.i), sum(u.w) from t join u on u.k = t.i",
      "sum(DISTINCT t.i)",
      joined,
    )
  }

  "a group" should "allow several distinct counts with sum" in {
    val _ = agreePaths(
      "select g, count(distinct i), count(distinct j), sum(j) from t group by g order by g",
      List(
        Vector(Cell.Utf8("x"), Cell.Int64(2L), Cell.Int64(3L), Cell.Int64(60L)),
        Vector(Cell.Utf8("y"), Cell.Int64(2L), Cell.Int64(3L), Cell.Int64(150L)),
      ),
      input,
    )
    val _ = agreePaths(
      "select g, count(distinct i), sum(j) from t group by g having count(distinct i) >= 2 order by g",
      List(
        Vector(Cell.Utf8("x"), Cell.Int64(2L), Cell.Int64(60L)),
        Vector(Cell.Utf8("y"), Cell.Int64(2L), Cell.Int64(150L)),
      ),
      input,
    )
    val _ = agreePaths(
      "select g, sum(j) from t group by g having count(distinct i) > 1 order by g",
      List(
        Vector(Cell.Utf8("x"), Cell.Int64(60L)),
        Vector(Cell.Utf8("y"), Cell.Int64(150L)),
      ),
      input,
    )
  }
