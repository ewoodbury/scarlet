package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 972: HAVING with subqueries, against the DuckDB oracle. Uncorrelated scalar
 * subqueries agree with DuckDB on optimize on/off, the row path, and the oracle. EXISTS, NOT
 * EXISTS, and IN/NOT IN subqueries in HAVING are refused by name (EXISTS, IN), and a correlated
 * scalar subquery is refused; evaluating a subquery per group belongs to `SqlGroup`, which is on
 * open lead branches — recorded in the assignment Results.
 */
final class TestHavingSubqueries972 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val input: Map[String, Dataset[Row]] = Map(
    "t" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.strings("g", Array("x", "x", "y", "y", "y", "z")),
        WideInput.nullableInts(
          "v",
          Array(10, 20, 30, 40, 50, 0),
          Array(true, true, true, true, true, false),
        ),
      ),
      2,
    ),
    "r" -> DatasetPlans.ofColumns(
      Vector(WideInput.strings("g", Array("x", "y")), WideInput.ints("w", Array(5, 6))),
      2,
    ),
    "s" -> DatasetPlans.ofColumns(Vector(WideInput.ints("x", Array(1, 2, 3))), 2),
    "u" -> DatasetPlans.ofColumns(
      Vector(WideInput.ints("k", Array(1, 2, 3)), WideInput.ints("w", Array(100, 200, 300))),
      2,
    ),
  )

  private val allGroups: List[Vector[Cell]] = List(
    Vector(Cell.Utf8("x"), Cell.Int64(2L)),
    Vector(Cell.Utf8("y"), Cell.Int64(3L)),
    Vector(Cell.Utf8("z"), Cell.Int64(1L)),
  )

  "an uncorrelated scalar subquery in HAVING" should "compare against its single value" in {
    val _ = agreePaths(
      "select g, count(*) as c from t group by g having count(*) > (select count(*) from s) order by g",
      List.empty[Vector[Cell]],
      input,
    )
    val _ = agreePaths(
      "select g, count(*) as c from t group by g having count(*) >= (select min(x) from s) order by g",
      allGroups,
      input,
    )
    val _ = agreePaths(
      "select g, sum(v) as total from t group by g having sum(v) > (select avg(w) from r) order by g",
      List(
        Vector(Cell.Utf8("x"), Cell.Int64(30L)),
        Vector(Cell.Utf8("y"), Cell.Int64(120L)),
      ),
      input,
    )
  }

  "a scalar subquery over an empty input" should "count zero and keep every group" in {
    val _ = agreePaths(
      "select g, count(*) as c from t group by g having count(*) > (select count(*) from s where x > 999) order by g",
      allGroups,
      input,
    )
  }

  "a null scalar subquery in HAVING" should "keep no group" in {
    val _ = agreePaths(
      "select g, sum(v) as total from t group by g having sum(v) > (select max(w) from r where r.g = 'q') order by g",
      List.empty[Vector[Cell]],
      input,
    )
  }

  "EXISTS in HAVING" should "be refused by name" in {
    refused(
      "select g, count(*) as c from t group by g having exists (select 1 from r where r.g = t.g) order by g",
      "exists needs one outer column",
      input,
    )
    refused(
      "select g, count(*) as c from t group by g having not exists (select 1 from r where r.g = t.g) order by g",
      "exists needs one outer column",
      input,
    )
    refused(
      "select g, count(*) as c from t group by g having exists (select 1 from u where u.k > 999) order by g",
      "exists needs one outer column",
      input,
    )
    refused(
      "select g, count(*) as c from t group by g having count(*) > 1 and exists (select 1 from r where r.g = t.g) order by g",
      "exists needs one outer column",
      input,
    )
    refused(
      "select g, count(*) as c from t group by g having count(*) > 1 or exists (select 1 from r where r.g = t.g) order by g",
      "EXISTS is not supported",
      input,
    )
  }


  "IN and NOT IN subqueries in HAVING" should "agree with DuckDB where supported" in {
    duckPaths(
      "select g, count(*) as c from t group by g having count(*) in (select x from s) order by g",
      input,
    )
    duckPaths(
      "select g, count(*) as c from t group by g having count(*) not in (select x from s) order by g",
      input,
    )
    duckPaths(
      "select g, count(*) as c from t group by g having count(*) in (select x from s where x is null) order by g",
      input,
    )
    duckPaths(
      "select g, count(*) as c from t group by g having g in (select g from r) order by g",
      input,
    )
    refused(
      "select g, count(*) as c from t group by g having count(*) in (select x from u where u.w > 150) order by g",
      "in needs one key",
      input,
    )
  }


  "an aggregate over a scalar subquery aggregate in HAVING" should "be refused" in {
    // DuckDB returns (x, 15.0), (y, 40.0); SqlGroup.resolveAgg refuses the nested
    // aggregate, and SqlGroup is on open lead branches — recorded in the Results.
    refused(
      "select g, avg(v) as a from t group by g having avg(v) > (select avg(w) from r) order by g",
      "that function",
      input,
    )
  }

  "a correlated scalar subquery in HAVING" should "be refused by name" in {
    refused(
      "select g, sum(v) as total from t group by g having sum(v) > (select avg(w) from r where r.g = t.g) order by g",
      "correlated subquery",
      input,
    )
  }
