package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1006: `GROUPING SETS`, `ROLLUP` and `CUBE` combinations, compared against DuckDB
 * through [[SqlQueryCheck.agreePaths]] (optimize on/off, row path, DuckDB oracle). Covers derived
 * tables with `LIMIT`, `HAVING` and `ORDER BY`, `GROUPING()` distinguishing a real NULL key from a
 * subtotal, empty grouping sets `()`, duplicate grouping sets, COUNT and SUM over all-NULL groups,
 * and a grouped result consumed by an outer derived table. Grouping sets over a join are refused
 * by name: the per-set plans union in a shape the executor cannot lower over a join (lead-owned
 * `SqlGroup`/`PhysicalPlanner`), recorded in the assignment's `## Results`. `WHERE false` refuses
 * even for a plain `GROUP BY`, so the empty-input case uses an empty table.
 */
final class TestGroupingSetsCombined1006 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  // sales: (g, h, v, rg): (x,a,10,1) (x,b,20,2) (y,a,30,1) (null,a,40,3) (x,null,0,2)
  // (y,b,null,3); v is null on the last row, g and h are null on one row each.
  private def sales: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.nullableStrings(
        "g",
        Array("x", "x", "y", "a", "x", "y"),
        Array(true, true, true, false, true, true),
      ),
      WideInput.nullableStrings(
        "h",
        Array("a", "b", "a", "a", "a", "b"),
        Array(true, true, true, true, false, true),
      ),
      WideInput.nullableInts(
        "v",
        Array(10, 20, 30, 40, 0, 0),
        Array(true, true, true, true, true, false),
      ),
      WideInput.ints("rg", Array(1, 2, 1, 3, 2, 3)),
    ),
    1,
  )

  // regions: rg 1, 2, 3 with labels L1, L2, L3; regions12 omits rg 3.
  private def regions: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("rg", Array(1, 2, 3)),
      WideInput.strings("label", Array("L1", "L2", "L3")),
    ),
    1,
  )

  private def regions12: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("rg", Array(1, 2)),
      WideInput.strings("label", Array("L1", "L2")),
    ),
    1,
  )

  private def emptySales: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.nullableStrings("g", Array.empty[String], Array.empty[Boolean]),
      WideInput.nullableStrings("h", Array.empty[String], Array.empty[Boolean]),
      WideInput.nullableInts("v", Array.empty[Int], Array.empty[Boolean]),
      WideInput.ints("rg", Array.empty[Int]),
    ),
    1,
  )

  private def tables: Map[String, Dataset[Row]] =
    Map(
      "sales" -> sales,
      "regions" -> regions,
      "regions12" -> regions12,
      "empty_sales" -> emptySales,
    )

  private def refused(sql: String, message: String): Unit =
    val thrown = intercept[IllegalArgumentException](Sql.run(sql, tables))
    thrown.getMessage should include(message)

  "ROLLUP with COUNT and SUM" should "match DuckDB" in {
    agreePaths(
      "select g, h, count(*), sum(v) from sales group by rollup(g, h) " +
        "order by g nulls last, h nulls last, count(*), sum(v)",
      List(
        Vector(Cell.Utf8("x"), Cell.Utf8("a"), Cell.Int64(1), Cell.Int64(10)),
        Vector(Cell.Utf8("x"), Cell.Utf8("b"), Cell.Int64(1), Cell.Int64(20)),
        Vector(Cell.Utf8("x"), Cell.Null, Cell.Int64(1), Cell.Int64(0)),
        Vector(Cell.Utf8("x"), Cell.Null, Cell.Int64(3), Cell.Int64(30)),
        Vector(Cell.Utf8("y"), Cell.Utf8("a"), Cell.Int64(1), Cell.Int64(30)),
        Vector(Cell.Utf8("y"), Cell.Utf8("b"), Cell.Int64(1), Cell.Null),
        Vector(Cell.Utf8("y"), Cell.Null, Cell.Int64(2), Cell.Int64(30)),
        Vector(Cell.Null, Cell.Utf8("a"), Cell.Int64(1), Cell.Int64(40)),
        Vector(Cell.Null, Cell.Null, Cell.Int64(1), Cell.Int64(40)),
        Vector(Cell.Null, Cell.Null, Cell.Int64(6), Cell.Int64(100)),
      ),
      tables,
    )
  }

  "CUBE with COUNT" should "match DuckDB" in {
    agreePaths(
      "select g, h, count(*) from sales group by cube(g, h) " +
        "order by g nulls last, h nulls last, count(*)",
      List(
        Vector(Cell.Utf8("x"), Cell.Utf8("a"), Cell.Int64(1)),
        Vector(Cell.Utf8("x"), Cell.Utf8("b"), Cell.Int64(1)),
        Vector(Cell.Utf8("x"), Cell.Null, Cell.Int64(1)),
        Vector(Cell.Utf8("x"), Cell.Null, Cell.Int64(3)),
        Vector(Cell.Utf8("y"), Cell.Utf8("a"), Cell.Int64(1)),
        Vector(Cell.Utf8("y"), Cell.Utf8("b"), Cell.Int64(1)),
        Vector(Cell.Utf8("y"), Cell.Null, Cell.Int64(2)),
        Vector(Cell.Null, Cell.Utf8("a"), Cell.Int64(1)),
        Vector(Cell.Null, Cell.Utf8("a"), Cell.Int64(3)),
        Vector(Cell.Null, Cell.Utf8("b"), Cell.Int64(2)),
        Vector(Cell.Null, Cell.Null, Cell.Int64(1)),
        Vector(Cell.Null, Cell.Null, Cell.Int64(1)),
        Vector(Cell.Null, Cell.Null, Cell.Int64(6)),
      ),
      tables,
    )
  }

  "GROUPING SETS with single keys and the empty set" should "match DuckDB" in {
    agreePaths(
      "select g, h, count(*) from sales group by grouping sets ((g), (h), ()) " +
        "order by g nulls last, h nulls last, count(*)",
      List(
        Vector(Cell.Utf8("x"), Cell.Null, Cell.Int64(3)),
        Vector(Cell.Utf8("y"), Cell.Null, Cell.Int64(2)),
        Vector(Cell.Null, Cell.Utf8("a"), Cell.Int64(3)),
        Vector(Cell.Null, Cell.Utf8("b"), Cell.Int64(2)),
        Vector(Cell.Null, Cell.Null, Cell.Int64(1)),
        Vector(Cell.Null, Cell.Null, Cell.Int64(1)),
        Vector(Cell.Null, Cell.Null, Cell.Int64(6)),
      ),
      tables,
    )
  }

  "GROUPING() distinguishing a real NULL from a subtotal" should "match DuckDB" in {
    agreePaths(
      "select g, grouping(g), count(*) from sales group by rollup(g) " +
        "order by g nulls last, grouping(g)",
      List(
        Vector(Cell.Utf8("x"), Cell.Int32(0), Cell.Int64(3)),
        Vector(Cell.Utf8("y"), Cell.Int32(0), Cell.Int64(2)),
        Vector(Cell.Null, Cell.Int32(0), Cell.Int64(1)),
        Vector(Cell.Null, Cell.Int32(1), Cell.Int64(6)),
      ),
      tables,
    )
  }

  "duplicate grouping sets" should "keep both copies" in {
    agreePaths(
      "select g, count(*) from sales group by grouping sets ((g), (g), ()) " +
        "order by g nulls last, count(*)",
      List(
        Vector(Cell.Utf8("x"), Cell.Int64(3)),
        Vector(Cell.Utf8("x"), Cell.Int64(3)),
        Vector(Cell.Utf8("y"), Cell.Int64(2)),
        Vector(Cell.Utf8("y"), Cell.Int64(2)),
        Vector(Cell.Null, Cell.Int64(1)),
        Vector(Cell.Null, Cell.Int64(1)),
        Vector(Cell.Null, Cell.Int64(6)),
      ),
      tables,
    )
  }

  "empty grouping sets only" should "match DuckDB" in {
    agreePaths(
      "select count(*), sum(v) from sales group by grouping sets ((), ())",
      List(Vector(Cell.Int64(6), Cell.Int64(100)), Vector(Cell.Int64(6), Cell.Int64(100))),
      tables,
    )
  }

  "SUM over all-NULL groups" should "match DuckDB" in {
    agreePaths(
      "select h, count(*), sum(v) from sales group by grouping sets ((h), ()) " +
        "order by h nulls last, count(*)",
      List(
        Vector(Cell.Utf8("a"), Cell.Int64(3), Cell.Int64(80)),
        Vector(Cell.Utf8("b"), Cell.Int64(2), Cell.Int64(20)),
        Vector(Cell.Null, Cell.Int64(1), Cell.Int64(0)),
        Vector(Cell.Null, Cell.Int64(6), Cell.Int64(100)),
      ),
      tables,
    )
  }

  "CUBE with HAVING" should "match DuckDB" in {
    agreePaths(
      "select g, h, count(*) from sales group by cube(g, h) having count(*) > 1 " +
        "order by g nulls last, h nulls last, count(*)",
      List(
        Vector(Cell.Utf8("x"), Cell.Null, Cell.Int64(3)),
        Vector(Cell.Utf8("y"), Cell.Null, Cell.Int64(2)),
        Vector(Cell.Null, Cell.Utf8("a"), Cell.Int64(3)),
        Vector(Cell.Null, Cell.Utf8("b"), Cell.Int64(2)),
        Vector(Cell.Null, Cell.Null, Cell.Int64(6)),
      ),
      tables,
    )
  }

  "ROLLUP with HAVING" should "match DuckDB" in {
    agreePaths(
      "select g, count(*) from sales group by rollup(g) having count(*) > 1 order by g nulls last",
      List(
        Vector(Cell.Utf8("x"), Cell.Int64(3)),
        Vector(Cell.Utf8("y"), Cell.Int64(2)),
        Vector(Cell.Null, Cell.Int64(6)),
      ),
      tables,
    )
  }

  "a derived table with LIMIT over a ROLLUP" should "match DuckDB" in {
    agreePaths(
      "select * from (select g, count(*) as c from sales group by rollup(g) " +
        "order by g nulls last, count(*) limit 3) d order by g nulls last, c",
      List(
        Vector(Cell.Utf8("x"), Cell.Int64(3)),
        Vector(Cell.Utf8("y"), Cell.Int64(2)),
        Vector(Cell.Null, Cell.Int64(1)),
      ),
      tables,
    )
  }

  "a grouped result consumed by an outer derived table" should "match DuckDB" in {
    agreePaths(
      "select d.g, d.c + 1 as c1 from (select g, count(*) as c from sales group by rollup(g)) d " +
        "order by d.g nulls last, c1",
      List(
        Vector(Cell.Utf8("x"), Cell.Int64(4)),
        Vector(Cell.Utf8("y"), Cell.Int64(3)),
        Vector(Cell.Null, Cell.Int64(2)),
        Vector(Cell.Null, Cell.Int64(7)),
      ),
      tables,
    )
  }

  "ROLLUP over an empty table" should "produce only the grand total" in {
    agreePaths(
      "select g, count(*) from empty_sales group by rollup(g) order by g nulls last",
      List(Vector(Cell.Null, Cell.Int64(0))),
      tables,
    )
  }

  "an INNER JOIN over a ROLLUP" should "be refused by name" in {
    refused(
      "select s.g, r.label, count(*) from sales s join regions r on r.rg = s.rg " +
        "group by rollup(s.g, r.label)",
      "grouping sets over a join are not supported",
    )
  }

  "a LEFT JOIN over a ROLLUP" should "be refused by name" in {
    refused(
      "select s.g, r.label, count(*) from sales s left join regions12 r on r.rg = s.rg " +
        "group by rollup(s.g, r.label)",
      "grouping sets over a join are not supported",
    )
  }

  "a comma join over a ROLLUP" should "be refused by name" in {
    refused(
      "select s.g, count(*) from sales s, regions r where r.rg = s.rg group by rollup(s.g)",
      "grouping sets over a join are not supported",
    )
  }
