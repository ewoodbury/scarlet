package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}

/**
 * Assignment 1219: text keys in `IN` lists and `IN` subqueries — nulls on both sides, empty
 * strings, non-ASCII text, and a table over 131,072 rows. Every agreeing query runs through
 * [[SqlQueryCheck.duckPaths]]: optimize on and off, the row path, and the DuckDB oracle.
 *
 * Literal `IN`/`NOT IN` over text already agrees (the `Utf8s` membership path in `SqlIn`).
 * `IN`/`NOT IN` of a text subquery is pinned as a refusal: the membership join needs a text join
 * kernel in the lead's files (`WideJoin` refuses Utf8 keys, `SqlFrom.requireJoinKey`).
 */
final class TestSqlTextKeysIn1219 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private val textValues: Vector[Cell] = Vector(
    Cell.Utf8("ap"),
    Cell.Utf8("eu"),
    Cell.Utf8("us"),
    Cell.Utf8(""),
    Cell.Utf8("café"),
    Cell.Utf8("naïve"),
    Cell.Null,
    Cell.Utf8("AP"),
    Cell.Utf8("a b"),
    Cell.Utf8("x"),
    Cell.Utf8("ap"),
    Cell.Utf8("café"),
    Cell.Null,
    Cell.Utf8("us"),
  )

  private val tables: Map[String, Dataset[Row]] = Map(
    "t" -> DatasetPlans.ofColumns(
      Vector(
        input("id", ColumnKind.Int32, (1 to textValues.size).toVector.map(Cell.Int32.apply)),
        input("s", ColumnKind.Utf8, textValues),
      ),
      1,
    ),
    "codes" -> DatasetPlans.ofColumns(
      Vector(
        input(
          "code",
          ColumnKind.Utf8,
          Vector(
            Cell.Utf8("ap"),
            Cell.Utf8("us"),
            Cell.Null,
            Cell.Utf8(""),
            Cell.Utf8("café"),
            Cell.Utf8("ap"),
          ),
        ),
        input("w", ColumnKind.Int32, Vector(1, 2, 3, 4, 5, 6).map(Cell.Int32.apply)),
      ),
      1,
    ),
    "empty" -> DatasetPlans.ofColumns(
      Vector(
        input("id", ColumnKind.Int32, Vector.empty),
        input("s", ColumnKind.Utf8, Vector.empty),
      ),
      1,
    ),
    "emptyin" -> DatasetPlans.ofColumns(
      Vector(
        input("code", ColumnKind.Utf8, Vector.empty),
        input("w", ColumnKind.Int32, Vector.empty),
      ),
      1,
    ),
  )

  private def agree(sql: String): Unit =
    val (scarlet, _) = duckPaths(sql, tables)
    val _ = scarlet

  "text IN with literals" should "match DuckDB" in {
    agree("select id, s from t where s in ('ap', 'us') order by id")
    agree("select id, s from t where s in ('ap') order by id")
    agree("select id, s from t where s in ('ap', 'ap', 'us') order by id")
    agree("select id, s from t where s in ('AP') order by id")
    agree("select id, s from t where s in ('ap', 'AP') order by id")
    agree("select id, s from t where s in ('') order by id")
    agree("select id, s from t where s in ('café', 'naïve') order by id")
    agree("select id, s from t where s in ('a b', 'x') order by id")
    agree("select id, s from t where s in () order by id")
  }

  "text NOT IN with literals" should "match DuckDB" in {
    agree("select id, s from t where s not in ('ap', 'us') order by id")
    agree("select id, s from t where s not in ('ap') order by id")
    agree("select id, s from t where s not in ('café') order by id")
  }

  "text IN with a NULL member" should "match DuckDB" in {
    agree("select id, s from t where s in ('ap', null) order by id")
    agree("select id, s from t where s not in ('ap', null) order by id")
    agree("select id, s from t where s not in ('ap', 'us', null) order by id")
  }

  "text IN in a CASE" should "match DuckDB" in {
    agree(
      "select id, case when s in ('ap', 'us') then 'yes' else 'no' end as r from t order by id",
    )
    agree(
      "select id, case when s not in ('ap', 'us') then 'yes' else 'no' end as r from t order by id",
    )
    agree(
      "select id, case when s in ('ap', null) then 'yes' else 'no' end as r from t order by id",
    )
  }

  "text IN over an empty input" should "return no rows" in {
    agree("select id, s from empty where s in ('ap', 'us') order by id")
  }

  "text IN of a subquery" should "be refused by name" in {
    // DuckDB returns (1, 'ap'), (3, 'us'), (4, ''), (5, 'café'), (11, 'ap'), (12, 'café'),
    // (14, 'us'). The membership join refuses Utf8 keys: SqlFrom.requireJoinKey and the
    // WideJoin kernel need a text join kernel in the lead's files.
    refused(
      "select id, s from t where s in (select code from codes) order by id",
      "a join key must be an int",
      tables,
    )
    // DuckDB returns no rows: the inner key contains a null.
    refused(
      "select id, s from t where s not in (select code from codes) order by id",
      "a join key must be an int",
      tables,
    )
    // DuckDB returns no rows: the inner key is empty.
    refused(
      "select id, s from t where s in (select code from emptyin) order by id",
      "a join key must be an int",
      tables,
    )
    // DuckDB returns every non-null s: ids 1, 2, 3, 4, 5, 6, 8, 9, 10, 11, 12, 14.
    refused(
      "select id, s from t where s not in (select code from emptyin) order by id",
      "a join key must be an int",
      tables,
    )
    // DuckDB returns (1, 'ap'), (3, 'us'), (4, ''), (5, 'café'), (11, 'ap'), (12, 'café'),
    // (14, 'us').
    refused(
      "select id, s from t where s in (select code from codes where w > 1) order by id",
      "a join key must be an int",
      tables,
    )
    // DuckDB returns (1, 'ap'), (11, 'ap'): only 'ap' survives count(*) > 1.
    refused(
      "select id, s from t where s in (select code from codes group by code having count(*) > 1) order by id",
      "a join key must be an int",
      tables,
    )
  }

  "text IN over more than 131072 rows" should "match DuckDB" in {
    val big = DatasetPlans.ofColumns(
      Vector(
        input("id", ColumnKind.Int32, (1 to 200000).toVector.map(Cell.Int32.apply)),
        input(
          "s",
          ColumnKind.Utf8,
          (1 to 200000).toVector.map { i =>
            i % 7 match
              case 0 => Cell.Null
              case 1 => Cell.Utf8("")
              case 2 => Cell.Utf8("ap")
              case 3 => Cell.Utf8("café")
              case 4 => Cell.Utf8("eu")
              case _ => Cell.Utf8(s"row$i")
          },
        ),
      ),
      1,
    )
    val bigTables = tables + ("big" -> big)
    val (scarlet, _) = duckPaths(
      "select s, count(*) as n from big where s in ('ap', 'café', '') group by s order by s",
      bigTables,
    )
    val _ = scarlet
    val (rows, _) = duckPaths(
      "select id, s from big where s in ('ap') order by id limit 5",
      bigTables,
    )
    val _ = rows
  }
