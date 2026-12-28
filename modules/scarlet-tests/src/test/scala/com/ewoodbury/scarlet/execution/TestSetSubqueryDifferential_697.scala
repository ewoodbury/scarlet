package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Differential suite for set operations and subqueries against the DuckDB oracle. Every query runs
 * through [[SqlQueryCheck.duckPaths]]: optimize on and off, the row path, and DuckDB on the same
 * tables, so each case exercises both `columnarExecution` settings. Fixtures carry duplicate keys,
 * NULL keys, and an empty table, and every query is ordered on all of its output columns so row
 * order is part of the comparison.
 */
final class TestSetSubqueryDifferential_697 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private def tables: Map[String, Dataset[Row]] =
    Map(
      "lft" -> DatasetPlans.ofColumns(
        Vector(
          input(
            "id",
            ColumnKind.Int32,
            Vector(
              Cell.Int32(1),
              Cell.Int32(1),
              Cell.Int32(2),
              Cell.Int32(3),
              Cell.Null,
              Cell.Int32(2),
            ),
          ),
          input(
            "v",
            ColumnKind.Int64,
            Vector(
              Cell.Int64(10),
              Cell.Int64(20),
              Cell.Int64(30),
              Cell.Int64(40),
              Cell.Int64(50),
              Cell.Int64(60),
            ),
          ),
        ),
        2,
      ),
      "rgt" -> DatasetPlans.ofColumns(
        Vector(
          input(
            "id",
            ColumnKind.Int32,
            Vector(Cell.Int32(1), Cell.Int32(2), Cell.Int32(2), Cell.Null, Cell.Int32(4)),
          ),
          input(
            "v",
            ColumnKind.Int64,
            Vector(
              Cell.Int64(100),
              Cell.Int64(200),
              Cell.Int64(210),
              Cell.Int64(300),
              Cell.Int64(400),
            ),
          ),
        ),
        2,
      ),
      "empty" -> DatasetPlans.ofColumns(
        Vector(
          input("id", ColumnKind.Int32, Vector.empty),
          input("v", ColumnKind.Int64, Vector.empty),
        ),
        1,
      ),
      "labels" -> DatasetPlans.ofColumns(
        Vector(
          input(
            "name",
            ColumnKind.Utf8,
            Vector(Cell.Utf8("x"), Cell.Utf8("x"), Cell.Null, Cell.Utf8("y"), Cell.Null),
          ),
          input(
            "k",
            ColumnKind.Int32,
            Vector(Cell.Int32(1), Cell.Int32(2), Cell.Null, Cell.Int32(3), Cell.Null),
          ),
        ),
        2,
      ),
      "lookup" -> DatasetPlans.ofColumns(
        Vector(
          input("id", ColumnKind.Int32, Vector(Cell.Int32(1), Cell.Int32(2), Cell.Null)),
          input("tag", ColumnKind.Utf8, Vector(Cell.Utf8("one"), Cell.Utf8("two"), Cell.Null)),
        ),
        2,
      ),
    )

  private def agree(sql: String): Unit =
    val (scarlet, _) = duckPaths(sql, tables)
    val _ = scarlet

  /** Ungrouped aggregate queries return one row, or a scalar `Value` for a lone count. */
  private def agreeScalar(sql: String): Unit =
    val fromDuck = DuckConformance.query(sql, tables, Set.empty)
    fromDuck should have length 1
    val fromScarlet = Sql.run(sql, tables) match
      case QueryResult.Value(Some(value), _) => List(Vector(Cell.Int64(value)))
      case QueryResult.Value(None, _) => fail("expected a scalar value")
      case QueryResult.Rows(rows) => rows.collect().toList.map(_.cells)
    sameRows(fromScarlet, fromDuck) shouldBe true

  "UNION" should "deduplicate duplicates and keep NULLs" in {
    agree("select id from lft union select id from rgt order by 1")
    agree("select id, v from lft union select id, v from rgt order by 1, 2")
  }

  it should "union with an empty input" in {
    agree("select id from lft union select id from empty order by 1")
    agree("select id from empty union select id from rgt order by 1")
  }

  "UNION ALL" should "keep duplicates" in {
    agree("select id from lft union all select id from rgt order by 1")
    agree("select id from empty union all select id from empty order by 1")
  }

  "INTERSECT" should "keep only common rows, including NULL" in {
    agree("select id from lft intersect select id from rgt order by 1")
    agree("select id, v from lft intersect select id, v from rgt order by 1, 2")
  }

  it should "intersect with an empty input" in {
    agree("select id from lft intersect select id from empty order by 1")
    agree("select id from empty intersect select id from rgt order by 1")
  }

  "INTERSECT ALL" should "keep the smaller multiplicity" in {
    agree("select id from lft intersect all select id from rgt order by 1")
    agree("select id from rgt intersect all select id from lft order by 1")
  }

  "EXCEPT" should "drop common rows, including NULL" in {
    agree("select id from lft except select id from rgt order by 1")
    agree("select id, v from lft except select id, v from rgt order by 1, 2")
  }

  it should "except an empty input" in {
    agree("select id from lft except select id from empty order by 1")
    agree("select id from empty except select id from rgt order by 1")
  }

  "EXCEPT ALL" should "subtract multiplicity" in {
    agree("select id from lft except all select id from rgt order by 1")
    agree("select id from rgt except all select id from lft order by 1")
  }

  "SELECT DISTINCT" should "deduplicate one column, NULL as one row" in {
    agree("select distinct id from lft order by 1")
    agree("select distinct name from labels order by 1")
  }

  it should "deduplicate several columns with NULL components" in {
    agree("select distinct name, k from labels order by 1, 2")
    agree("select distinct id, v from lft order by 1, 2")
  }

  it should "count distinct values, NULLs excluded" in {
    agreeScalar("select count(distinct id) as d from lft")
    agreeScalar("select count(distinct name) as d from labels")
    agreeScalar("select count(distinct id) as d from empty")
  }

  "IN" should "match a subquery, NULL in the column" in {
    agree("select id from lft where id in (select id from rgt) order by id, v")
    agree("select id from rgt where id in (select id from lft) order by id, v")
  }

  it should "return no rows for NOT IN when the subquery holds a NULL" in {
    agree("select id from lft where id not in (select id from rgt) order by id, v")
    agree("select id from lft where id not in (select id from lookup) order by id, v")
  }

  it should "match an empty subquery" in {
    agree("select id from lft where id in (select id from empty) order by id, v")
    agree("select id from lft where id not in (select id from empty) order by id, v")
  }

  "EXISTS" should "match a correlated subquery" in {
    agree(
      "select id from lft where exists (select 1 from rgt where rgt.id = lft.id) order by id, v",
    )
    agree(
      "select id from lft where not exists (select 1 from rgt where rgt.id = lft.id) order by id, v",
    )
  }

  "scalar subqueries" should "return one row and NULL" in {
    agree("select id, (select max(v) from lft) as m from rgt order by id, v")
    agree(
      "select id, (select tag from lookup where lookup.id = lft.id) as tag from lft order by id, v",
    )
  }

  it should "return no rows" in {
    agree("select id, (select v from lft where v > 1000) as m from rgt order by id, v")
  }

  "correlated subqueries" should "filter in WHERE and compute in the select list" in {
    agree(
      "select id from lft where id = (select id from lookup where lookup.id = lft.id) order by id, v",
    )
    agree(
      "select id, (select tag from lookup where lookup.id = lft.id) as m from lft order by id, v",
    )
  }

  "CTEs" should "be referenced twice" in {
    agree(
      "with common as (select id from lft) select id from common union all select id from common order by 1",
    )
  }

  it should "shadow a base table" in {
    agree(
      "with lft as (select id from rgt where id is not null) select id from lft order by 1",
    )
  }

  "derived tables" should "keep ORDER BY ... LIMIT inside" in {
    agree(
      "select id from (select id from lft order by v desc limit 2) t order by id",
    )
    agree(
      "select id, v from (select id, v from rgt order by v desc limit 3) t order by id, v",
    )
  }
