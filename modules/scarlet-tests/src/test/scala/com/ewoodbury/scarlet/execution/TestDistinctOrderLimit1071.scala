package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}

/**
 * Assignment 1071: `SELECT DISTINCT` on one and several columns, with `ORDER BY` on selected
 * expressions, `LIMIT`/`OFFSET`, inside derived tables, after joins, with NULLs and duplicates.
 * Every agreeing query runs through [[SqlQueryCheck.duckPaths]]: optimize on and off, the row
 * path, and the DuckDB oracle.
 *
 * Four shapes are refused by name (`ORDER BY is not supported`, from the reserved `SqlOrder` /
 * `SqlFinish`): `NULLS FIRST` and ordering a DISTINCT by a non-selected column. One shape is
 * pinned pending: `ORDER BY length(region)` ties on every value, so DuckDB and Scarlet return
 * different valid orders. DuckDB expected rows for all five are recorded in the assignment's
 * `## Results`.
 */
final class TestDistinctOrderLimit1071 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private val tables: Map[String, Dataset[Row]] = Map(
    "t" -> DatasetPlans.ofColumns(
      Vector(
        input("id", ColumnKind.Int32, Vector(1, 2, 3, 4, 5, 6, 7, 8, 9, 10).map(Cell.Int32.apply)),
        input(
          "region",
          ColumnKind.Utf8,
          Vector(
            Cell.Utf8("eu"),
            Cell.Utf8("us"),
            Cell.Utf8("eu"),
            Cell.Null,
            Cell.Utf8("us"),
            Cell.Utf8("eu"),
            Cell.Utf8("ap"),
            Cell.Utf8("us"),
            Cell.Null,
            Cell.Utf8("ap"),
          ),
        ),
        input(
          "amt",
          ColumnKind.Int32,
          Vector(
            Cell.Int32(10),
            Cell.Int32(20),
            Cell.Int32(10),
            Cell.Null,
            Cell.Int32(20),
            Cell.Int32(30),
            Cell.Int32(10),
            Cell.Int32(40),
            Cell.Int32(20),
            Cell.Null,
          ),
        ),
      ),
      1,
    ),
    "empty" -> DatasetPlans.ofColumns(
      Vector(
        input("id", ColumnKind.Int32, Vector.empty),
        input("region", ColumnKind.Utf8, Vector.empty),
        input("amt", ColumnKind.Int32, Vector.empty),
      ),
      1,
    ),
  )

  private def agree(sql: String): Unit =
    val (scarlet, _) = duckPaths(sql, tables)
    val _ = scarlet

  private def refused(sql: String): Unit =
    refused(sql, "ORDER BY is not supported", tables)

  "DISTINCT on one column" should "order by the column, ascending and descending" in {
    agree("select distinct region from t order by region")
    agree("select distinct region from t order by region desc")
    agree("select distinct amt from t order by amt")
    agree("select distinct amt from t order by amt desc limit 3")
  }

  "DISTINCT on several columns" should "order by both, in either direction" in {
    agree("select distinct region, amt from t order by region, amt")
    agree("select distinct region, amt from t order by amt desc, region")
    agree("select distinct id, region from t order by region, id limit 4")
  }

  "DISTINCT with an ordinal" should "order by the first selected column" in {
    agree("select distinct region from t order by 1")
  }

  "DISTINCT with LIMIT" should "take the first rows of the input or the order" in {
    agree("select distinct region from t limit 2")
    agree("select distinct region from t order by region limit 2 offset 1")
    agree("select distinct region from t order by region limit 0")
    agree("select distinct amt from t order by amt limit 2 offset 100")
    agree("select distinct region, amt from t order by amt limit 2")
  }

  "DISTINCT with a filter" should "deduplicate the surviving rows" in {
    agree("select distinct region, amt from t where amt > 15 order by region, amt limit 3")
  }

  "DISTINCT with an expression" should "order by the expression" in {
    agree("select distinct region, amt from t order by amt + 1")
    agree("select distinct region from t order by upper(region)")
    agree("select distinct region from t order by length(region), region")
  }

  "DISTINCT with NULLS LAST" should "put NULLs last, ascending and descending" in {
    agree("select distinct region from t order by region nulls last")
    agree("select distinct region from t order by region desc nulls last")
  }

  "DISTINCT inside a derived table" should "keep its order and limit" in {
    agree("select distinct region from (select region from t) d order by region")
    agree("select * from (select distinct region from t order by region limit 2) d")
  }

  "DISTINCT after a join" should "deduplicate the joined rows" in {
    agree("select distinct t.region from t join t as u on u.id = t.id order by t.region limit 3")
  }

  "DISTINCT over an empty input" should "return no rows" in {
    agree("select distinct region from empty order by region")
    agree("select distinct region, amt from empty order by region, amt")
  }

  "NULLS FIRST" should "be refused by name" in {
    // DuckDB returns (null, ap, eu, us).
    refused("select distinct region from t order by region nulls first")
  }

  "descending NULLS FIRST" should "be refused by name" in {
    // DuckDB returns (null, us, eu, ap).
    refused("select distinct region from t order by region desc nulls first")
  }

  "ordering a DISTINCT by a non-selected id" should "be refused by name" in {
    // DuckDB returns (eu, us, null, ap), in first-occurrence order.
    refused("select distinct region from t order by id")
  }

  "ordering a DISTINCT by a non-selected amount" should "be refused by name" in {
    // DuckDB returns (ap, eu, us, null).
    refused("select distinct region from t order by amt")
  }

  "ordering by a tying expression" should "keep Scarlet's current order, pending DuckDB parity" in {
    // Every region has length 2 (NULL last), so the order among the values is unspecified.
    // DuckDB returns (ap, us, eu, null); Scarlet returns the input order (eu, us, ap, null).
    val (scarlet, _) = samePaths("select distinct region from t order by length(region)", tables)
    scarlet shouldBe List(
      Vector(Cell.Utf8("eu")),
      Vector(Cell.Utf8("us")),
      Vector(Cell.Utf8("ap")),
      Vector(Cell.Null),
    )
  }
