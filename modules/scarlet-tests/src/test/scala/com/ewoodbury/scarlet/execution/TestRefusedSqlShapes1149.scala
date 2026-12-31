package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}

/**
 * Assignment 1149: SQL shapes that are now refused give a clear named error, and the nearby valid
 * forms still match DuckDB. Agreeing queries run through [[SqlQueryCheck.duckPaths]]. Second
 * statements, `SELECT INTO`, `FOR UPDATE` and schema qualifiers are already pinned in
 * `TestSqlUnreadClauses`; this suite adds `TABLESAMPLE`, unknown table qualifiers, ambiguous bare
 * names in the select list, `ORDER BY`, `HAVING` and join `ON`, a trailing `;;`, and
 * `from t final`.
 *
 * Three bare-name shapes are pinned as `pending` with DuckDB's expected error recorded in the
 * assignment's `## Results`: when both join sides contribute the same-named column, Scarlet picks
 * one side instead of refusing the ambiguity. Fixing the binding needs `SqlFrom` / `SqlParse`,
 * which stay reserved until `fix/lead-launch-answers` merges.
 */
final class TestRefusedSqlShapes1149 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private val tables: Map[String, Dataset[Row]] = Map(
    "t" -> DatasetPlans.ofColumns(
      Vector(
        input("id", ColumnKind.Int32, Vector(1, 2, 3, 4, 5, 6).map(Cell.Int32.apply)),
        input("k", ColumnKind.Int32, Vector(1, 1, 2, 2, 3, 3).map(Cell.Int32.apply)),
        input("v", ColumnKind.Int32, Vector(10, 20, 30, 40, 50, 60).map(Cell.Int32.apply)),
      ),
      1,
    ),
    "u" -> DatasetPlans.ofColumns(
      Vector(
        input("id", ColumnKind.Int32, Vector(2, 3, 7).map(Cell.Int32.apply)),
        input("k", ColumnKind.Int32, Vector(1, 3, 1).map(Cell.Int32.apply)),
        input("v", ColumnKind.Int32, Vector(20, 30, 70).map(Cell.Int32.apply)),
      ),
      1,
    ),
  )

  private def agree(sql: String): Unit =
    val (scarlet, _) = duckPaths(sql, tables)
    val _ = scarlet

  "TABLESAMPLE" should "be refused by name" in {
    refused("select id from t tablesample bernoulli (10)", "SAMPLE is not supported", tables)
    refused("select id from t tablesample bernoulli (10%)", "SAMPLE is not supported", tables)
    refused("select id from t tablesample (10)", "TABLESAMPLE", tables)
    refused("select id from t tablesample reservoir (10)", "TABLESAMPLE", tables)
    refused("select id from t tablesample (10%)", "TABLESAMPLE", tables)
  }

  "a qualifier naming a table not in the query" should "be refused by name" in {
    refused("select zz.id from t", "is not in the tables of the query", tables)
    refused("select id from t where zz.k = 1", "is not in the tables of the query", tables)
    refused("select u.id from t", "is not in the tables of the query", tables)
  }

  "a second statement" should "be refused by name" in {
    refused("select id from t;; select id from t", "more than one statement", tables)
    refused("select id from t; drop table t", "more than one statement", tables)
    refused("select id from t;; junk", "more than one statement", tables)
  }

  "repeated trailing semicolons" should "match DuckDB" in {
    agree("select id from t;;")
    agree("select id from t; ;")
    agree("select id from t;;;")
    agree("select id from t limit 2;;")
  }

  "FINAL after a table" should "be a no-op, and FINAL after a WHERE still refused" in {
    agree("select id from t final order by id")
    refused("select id from t where id = 1 final", "FINAL", tables)
  }

  "a bare name on both sides of a join" should "be refused by name" in {
    refused("select k from t join u on t.id = u.id", "is on both sides of the join", tables)
    refused("select v from t join u on t.id = u.id", "is on both sides of the join", tables)
    refused("select id from t join u on t.id = u.k", "is on both sides of the join", tables)
    refused(
      "select t.id, u.id from t join u on id = id",
      "is on both sides of the join",
      tables,
    )
    refused(
      "select t.id from t join u on t.id = u.id and k > 1",
      "is on both sides of the join",
      tables,
    )
    refused(
      "select id from t join u on t.id = u.id order by k",
      "is on both sides of the join",
      tables,
    )
  }

  "a bare name in HAVING over a non-grouped column" should "be refused by name" in {
    // DuckDB errors: ambiguous reference to "id". Scarlet refuses the shape outright.
    refused(
      "select t.k, count(*) as n from t join u on t.id = u.id group by t.k having id > 1",
      "that SQL syntax is not supported",
      tables,
    )
  }

  "a bare name in the select list of a same-named join" should "be refused as ambiguous" in {
    // DuckDB errors: Ambiguous reference to column name "id". Scarlet returns (2), (3),
    // picking one side.
    // bare-name binding needs SqlFrom/SqlParse, reserved until fix/lead-launch-answers merges
    pending
  }

  "a bare name in HAVING over both grouped keys" should "be refused as ambiguous" in {
    // DuckDB errors: Ambiguous reference to column name "k". Scarlet returns (2, 3, 1),
    // picking one side.
    // bare-name binding needs SqlFrom/SqlParse, reserved until fix/lead-launch-answers merges
    pending
  }

  "a bare name in ORDER BY after projecting both sides" should "be refused as ambiguous" in {
    // DuckDB errors: Ambiguous reference to column name "id". Scarlet returns (2, 2), (3, 3).
    // bare-name binding needs SqlFrom/SqlParse, reserved until fix/lead-launch-answers merges
    pending
  }

  "qualified forms of the same queries" should "match DuckDB" in {
    agree("select t.id from t join u on t.id = u.id")
    agree("select t.id, u.id from t join u on t.id = u.id")
    agree("select t.id from t join u on t.id = u.id order by t.id")
    agree("select t.id, u.id from t join u on t.id = u.id order by t.id")
    agree("select t.id as x from t join u on t.id = u.id order by x")
    agree("select t.id from t join u on t.id = u.id order by id")
    agree(
      "select t.k, u.k, count(*) as n from t join u on t.id = u.id group by t.k, u.k having count(*) > 1",
    )
    agree("select id from t where id in (1, 2, 3)")
  }

  "a single trailing semicolon" should "still match DuckDB" in {
    agree("select id from t;")
    agree("select id from t limit 2;")
  }
