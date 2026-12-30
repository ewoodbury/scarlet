package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}

/**
 * Assignment 1136: `IN` and `NOT IN` with 50 to 500 literals — duplicate literals, a NULL member,
 * mixed int/long/double literals and string lists — in `WHERE`, `CASE` and join conditions. Every
 * agreeing query runs through [[SqlQueryCheck.duckPaths]]: optimize on and off, the row path, and
 * the DuckDB oracle. Small lists are covered by assignment 794.
 *
 * Three shapes are pinned as refusals with DuckDB's expected rows recorded in the assignment's
 * `## Results`: an int column tested against a long literal above the int range, a mixed
 * int/double/long list on an int column, and `NOT IN` in a join condition.
 */
final class TestLargeInLists1136 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private val ks = (1 to 40).toVector

  private val tables: Map[String, Dataset[Row]] = Map(
    "t" -> DatasetPlans.ofColumns(
      Vector(
        input("k", ColumnKind.Int32, ks.map(Cell.Int32.apply)),
        input(
          "v",
          ColumnKind.Int32,
          ks.map(i => if i % 9 == 0 then Cell.Null else Cell.Int32(i * 10)),
        ),
        input(
          "s",
          ColumnKind.Utf8,
          ks.map(i => if i % 7 == 0 then Cell.Null else Cell.Utf8(s"row$i")),
        ),
        input("f", ColumnKind.Float64, ks.map(i => Cell.Float64(i * 1.5))),
        input("lng", ColumnKind.Int64, ks.map(i => Cell.Int64(i.toLong * 1000000000L))),
      ),
      1,
    ),
    "u" -> DatasetPlans.ofColumns(
      Vector(
        input("k", ColumnKind.Int32, Vector(1, 2, 3, 4, 5, 6, 7, 8, 9, 10).map(Cell.Int32.apply)),
        input("w", ColumnKind.Utf8, Vector.fill(10)(Cell.Utf8("x"))),
      ),
      1,
    ),
    "empty" -> DatasetPlans.ofColumns(
      Vector(
        input("k", ColumnKind.Int32, Vector.empty),
        input("v", ColumnKind.Int32, Vector.empty),
        input("s", ColumnKind.Utf8, Vector.empty),
        input("f", ColumnKind.Float64, Vector.empty),
        input("lng", ColumnKind.Int64, Vector.empty),
      ),
      1,
    ),
  )

  private def agree(sql: String): Unit =
    val (scarlet, _) = duckPaths(sql, tables)
    val _ = scarlet

  private val list50 = (1 to 50).mkString(", ")
  private val list200 = (1 to 200).mkString(", ")
  private val list500 = (1 to 500).mkString(", ")

  "IN with 50 to 500 literals" should "match DuckDB" in {
    agree(s"select k, v from t where k in ($list50) order by k")
    agree(s"select k, v from t where k in ($list200) order by k")
    agree(s"select k, v from t where k in ($list500) order by k")
    agree(s"select k, v from t where k not in ($list50) order by k")
    agree(s"select k, v from t where k in ($list50) and v > 100 order by k")
    agree("select k, v from t where k in (1) order by k")
    agree("select k, v from t where k in () order by k")
  }

  "IN with duplicate literals" should "match DuckDB" in {
    agree(s"select k, v from t where k in ($list50, $list50) order by k")
    agree(s"select k, v from t where k in (${Vector.fill(100)("2").mkString(", ")}) order by k")
  }

  "IN with a NULL member" should "match DuckDB" in {
    agree(s"select k, v from t where k in ($list50, null) order by k")
    agree(s"select k, v from t where k not in ($list50, null) order by k")
    agree(s"select k, v from t where k in ($list200, null) order by k")
    agree(s"select k, v from t where k not in ($list200, null) order by k")
  }

  "IN over a column with NULL values" should "match DuckDB" in {
    agree(s"select k, v from t where v in (${(10 to 400 by 10).mkString(", ")}) order by k")
    agree(s"select k, v from t where v not in (${(10 to 400 by 10).mkString(", ")}) order by k")
  }

  "IN over an empty input" should "return no rows" in {
    agree(s"select k, v from empty where k in ($list50) order by k")
  }

  "IN over long columns" should "match DuckDB" in {
    agree("select k, lng from t where lng in (1000000000, 2000000000, 3000000000) order by k")
    agree(
      "select k, lng from t where lng in (1000000000, 2000000000, 4000000000, null) order by k",
    )
  }

  "IN over double columns" should "match DuckDB" in {
    agree("select k, f from t where f in (1.5, 3.0, 4.5, 60.0) order by k")
    agree("select k, f from t where f not in (1.5, 3.0) order by k")
    agree("select k, f from t where f in (1, 2, 3) order by k")
  }

  "IN over string columns" should "match DuckDB" in {
    agree(
      s"select k, s from t where s in (${(1 to 30).map(i => s"'row$i'").mkString(", ")}) order by k",
    )
    agree(
      s"select k, s from t where s not in (${(1 to 30).map(i => s"'row$i'").mkString(", ")}, null) order by k",
    )
  }

  "IN in a CASE" should "match DuckDB" in {
    agree(
      s"select k, case when k in ($list50) then 'yes' else 'no' end as r from t order by k",
    )
    agree(
      s"select k, case when k not in ($list50) then 'yes' else 'no' end as r from t order by k",
    )
  }

  "IN in a join condition" should "match DuckDB" in {
    agree(s"select t.k, u.w from t join u on u.k = t.k and t.k in ($list50) order by t.k")
  }

  "an int column against a long literal above the int range" should "be refused by name" in {
    // DuckDB returns (1, 10), (2, 20), (40, 400).
    refusedAtCollect(
      "select k, v from t where k in (1, 2, 3000000000, 40) order by k",
      "does not fit an int column",
      tables,
    )
  }

  "a mixed int, double and long list on an int column" should "be refused by name" in {
    // DuckDB returns (1, 10), (3, 30).
    refusedAtCollect(
      "select k, v from t where v in (10, 20.5, 30, 3000000000) order by k",
      "that SQL syntax is not supported",
      tables,
    )
  }

  "NOT IN in a join condition" should "be refused by name" in {
    // DuckDB returns no rows: every u.k is in 1..50.
    refusedAtCollect(
      s"select t.k, u.w from t join u on u.k = t.k and t.k not in ($list50) order by t.k",
      "IN is not supported",
      tables,
    )
  }
