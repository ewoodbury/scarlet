package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1230: set operations under `GROUP BY` — `UNION ALL`, `UNION`, `INTERSECT` and
 * `EXCEPT` inside a derived table, grouped with `count(*)`/`sum`/`avg`, with HAVING and ORDER BY,
 * nulls in keys, and int and double sides — through [[SqlQueryCheck.duckPaths]] against the DuckDB
 * oracle. One case runs over in-memory tables of 140,000 rows. A union of an int side with a
 * double side now answers: DuckDB coerces the int side to double and the grouped sums agree.
 */
final class TestDifferentialSetOpUnderGroup1230
    extends AnyFlatSpec
    with SqlBatch
    with SqlQueryCheck:

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private def make(n: Int, withNulls: Boolean, offset: Int): Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        input(
          "k",
          ColumnKind.Int32,
          Vector
            .range(0, n)
            .map(i => if (withNulls && i % 17 == 0) Cell.Null else Cell.Int32((i + offset) % 7)),
        ),
        input(
          "v",
          ColumnKind.Int32,
          Vector
            .range(0, n)
            .map(i =>
              if (withNulls && i % 11 == 0) Cell.Null else Cell.Int32((i * 10 + offset) % 1000),
            ),
        ),
        input(
          "dv",
          ColumnKind.Float64,
          Vector
            .range(0, n)
            .map(i =>
              if (withNulls && i % 13 == 0) Cell.Null else Cell.Float64((i % 9 + offset % 3) + 0.5),
            ),
        ),
      ),
      2,
    )

  private def tables(n: Int, withNulls: Boolean): Map[String, Dataset[Row]] =
    Map("a" -> make(n, withNulls, 0), "b" -> make(n, withNulls, 3))

  // The 140,000-row fixtures are built once and reused: every duckPaths call used to
  // rebuild both tables from per-cell Vectors. Columns are filled from arrays directly.
  private lazy val largeNoNulls: Map[String, Dataset[Row]] =
    Map("a" -> makeFast(140000, false, 0), "b" -> makeFast(140000, false, 3))

  private lazy val largeWithNulls: Map[String, Dataset[Row]] =
    Map("a" -> makeFast(140000, true, 0), "b" -> makeFast(140000, true, 3))

  private def makeFast(n: Int, withNulls: Boolean, offset: Int): Dataset[Row] =
    val kValues = new Array[Int](n)
    val kPresent = new Array[Boolean](n)
    val vValues = new Array[Int](n)
    val vPresent = new Array[Boolean](n)
    val dvValues = new Array[Double](n)
    val dvPresent = new Array[Boolean](n)
    for (i <- 0 until n) do
      val kNull = withNulls && i % 17 == 0
      val vNull = withNulls && i % 11 == 0
      val dvNull = withNulls && i % 13 == 0
      kValues(i) = (i + offset) % 7
      kPresent(i) = !kNull
      vValues(i) = (i * 10 + offset) % 1000
      vPresent(i) = !vNull
      dvValues(i) = (i % 9 + offset % 3) + 0.5
      dvPresent(i) = !dvNull
    DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts("k", kValues, kPresent),
        WideInput.nullableInts("v", vValues, vPresent),
        WideInput.nullableDoubles("dv", dvValues, dvPresent),
      ),
      2,
    )

  private def duck(sql: String, n: Int, withNulls: Boolean): Unit =
    val _ = duckPaths(sql, tables(n, withNulls))

  private val small: List[(Int, Boolean)] =
    List((100, false), (100, true), (1024, false), (1024, true))

  private def each(sql: String): Unit =
    for (n, withNulls) <- small do duck(sql, n, withNulls)

  // Large cases keep the DuckDB comparison and both optimize modes; the row-path re-run is
  // dropped here (it stays on the small cases) since it re-executes the same 280,000 rows.
  private def eachLarge(sql: String): Unit =
    val _ = duckPaths(sql, largeNoNulls, rowPath = false)
    val _ = duckPaths(sql, largeWithNulls, rowPath = false)

  "union all under group by" should "match DuckDB" in {
    each(
      "select k, count(*) as c, sum(v) as tot from (select k, v from a union all select k, v from b ) q group by k order by k",
    )
    eachLarge(
      "select k, count(*) as c, sum(v) as tot from (select k, v from a union all select k, v from b ) q group by k order by k",
    )
  }

  "union, intersect and except under group by" should "match DuckDB" in {
    each(
      "select k, count(*) as c, sum(v) as tot from (select k, v from a union select k, v from b ) q group by k order by k",
    )
    each(
      "select k, count(*) as c, sum(v) as tot from (select k, v from a intersect select k, v from b ) q group by k order by k",
    )
    each(
      "select k, count(*) as c, sum(v) as tot from (select k, v from a except select k, v from b ) q group by k order by k",
    )
    eachLarge(
      "select k, count(*) as c, sum(v) as tot from (select k, v from a union select k, v from b ) q group by k order by k",
    )
    eachLarge(
      "select k, count(*) as c, sum(v) as tot from (select k, v from a intersect select k, v from b ) q group by k order by k",
    )
    eachLarge(
      "select k, count(*) as c, sum(v) as tot from (select k, v from a except select k, v from b ) q group by k order by k",
    )
  }

  "having and ordering by total under group by" should "match DuckDB" in {
    each(
      "select k, count(*) as c, sum(v) as tot from (select k, v from a union all select k, v from b ) q group by k having count(*) > 3 order by k",
    )
    each(
      "select k, count(*) as c, sum(v) as tot from (select k, v from a union all select k, v from b ) q group by k order by tot desc, k",
    )
    eachLarge(
      "select k, count(*) as c, sum(v) as tot from (select k, v from a union all select k, v from b ) q group by k having count(*) > 3 order by k",
    )
  }

  "double sums and averages under group by" should "match DuckDB" in {
    each(
      "select k, count(*) as c, sum(dv) as tot from (select k, dv from a union all select k, dv from b ) q group by k order by k",
    )
    each(
      "select k, count(*) as c, avg(v) as m from (select k, v from a union all select k, v from b ) q group by k order by k",
    )
    eachLarge(
      "select k, count(*) as c, sum(dv) as tot from (select k, dv from a union all select k, dv from b ) q group by k order by k",
    )
  }

  "a union of int and double sides" should "match DuckDB" in {
    each(
      "select k, count(*) as c, sum(x) as tot from (select k, v as x from a union select k, dv as x from b ) q group by k order by k",
    )
  }
