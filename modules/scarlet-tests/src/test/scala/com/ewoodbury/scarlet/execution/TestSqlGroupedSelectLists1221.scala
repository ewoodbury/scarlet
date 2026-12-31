package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}

/**
 * Grouped select lists with a key left unselected, a literal in the select list, and arithmetic
 * over aggregates and keys (assignment 1218's sibling, 1221). Checked against DuckDB through
 * [[SqlQueryCheck.duckPaths]], including null keys, empty groups, and a table with more than
 * 131,072 rows.
 */
final class TestSqlGroupedSelectLists1221 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private val t: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      input(
        "g",
        ColumnKind.Utf8,
        Vector(
          Cell.Utf8("a"),
          Cell.Utf8("a"),
          Cell.Utf8("b"),
          Cell.Null,
          Cell.Utf8("b"),
          Cell.Utf8("a"),
        ),
      ),
      input("k", ColumnKind.Int32, Vector(1, 1, 2, 3, 2, 3).map(Cell.Int32.apply)),
      input(
        "x",
        ColumnKind.Int32,
        Vector(
          Cell.Int32(10),
          Cell.Int32(20),
          Cell.Int32(5),
          Cell.Int32(7),
          Cell.Null,
          Cell.Int32(30),
        ),
      ),
      input("y", ColumnKind.Int32, Vector(1, 2, 3, 4, 5, 6).map(Cell.Int32.apply)),
    ),
    2,
  )

  private val big: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      input("k", ColumnKind.Int32, Vector.tabulate(131073)(i => Cell.Int32(i % 4))),
      input("x", ColumnKind.Int32, Vector.tabulate(131073)(i => Cell.Int32(i % 10))),
      input("y", ColumnKind.Int32, Vector.tabulate(131073)(i => Cell.Int32((i * 3) % 7))),
    ),
    3,
  )

  private val tables: Map[String, Dataset[Row]] = Map("t" -> t, "big" -> big)

  private def agree(sql: String): Unit =
    val _ = duckPaths(sql, tables)

  "a key left unselected" should "match DuckDB" in {
    agree("select sum(x) as s from t group by g order by s")
    agree("select sum(x) as s from t group by g, k order by s")
    agree("select count(*) as n from t group by g order by g")
  }

  "a literal in the select list" should "match DuckDB" in {
    agree("select g, 'lit' as c, count(*) as n from t group by g order by g")
    agree("select g, 42 as c, count(*) as n from t group by g order by g")
    agree("select g, -1 as c, sum(x) as s from t group by g order by g")
  }

  "arithmetic over aggregates" should "match DuckDB" in {
    agree("select g, sum(x) / count(*) as avgx from t group by g order by g")
    agree("select g, sum(x) - sum(y) as d from t group by g order by g")
    agree("select g, avg(x) as a from t group by g order by g")
    agree("select g, sum(x) * 2 - sum(y) as d from t group by g order by g")
  }

  "arithmetic over a key" should "match DuckDB" in {
    agree("select k + 1 as kk, count(*) as n from t group by k order by kk")
    agree("select g, k * 2 as kk, count(*) as n from t group by g, k order by g, kk")
  }

  "HAVING over the same expressions" should "match DuckDB" in {
    agree("select g, sum(x) as s from t group by g having sum(x) / count(*) > 10 order by g")
    agree("select g from t group by g, k having k > 1 order by g")
    agree("select g, count(*) as n from t group by g having count(*) > 1 + 1 order by g")
    agree("select g, sum(x) as s from t group by g having sum(x) - sum(y) > 20 order by g")
  }

  "ORDER BY over the same expressions" should "match DuckDB" in {
    agree("select g, sum(x) - sum(y) as d from t group by g order by sum(x) - sum(y)")
    agree("select g, sum(x) as s from t group by g order by s desc")
    agree("select g, count(*) as n from t group by g order by 1")
  }

  "an empty group set" should "match DuckDB" in {
    agree("select g, count(*) as n from t group by g having count(*) > 100 order by g")
    agree("select g, sum(x) / count(*) as a from t group by g having sum(x) > 1000 order by g")
  }

  "arithmetic over aggregates on more than 131,072 rows" should "match DuckDB" in {
    agree("select k, sum(x) - sum(y) as d from big group by k order by k")
    agree("select k, sum(x) / count(*) as a from big group by k order by k")
    agree("select sum(x) / count(*) as a from big group by k order by a")
  }
