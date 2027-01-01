package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1120: nested simple and searched `CASE`. Branches nest two or three deep, return
 * NULL, mix Int32 and Int64 branches, sit inside aggregates and grouping keys, and compare against
 * NULL (which never matches, so the `IS NULL` arm decides). Every agreeing query runs through
 * [[SqlQueryCheck.agreePaths]] against the DuckDB oracle. A `CASE` returning a decimal literal is
 * pinned with `samePaths`: Scarlet carries it as a `Decimal(11, 1)` while the DuckDB oracle
 * reports a narrower decimal, though the values agree. A `CASE` inside a `HAVING` aggregate and a
 * `CASE` in a filter are refused by name, with DuckDB's expected rows recorded. A `CASE`
 * returning booleans agrees since 887 bound boolean literals. Simple nested `CASE` in a join key is covered by 974 and mixed Int32/Int64
 * branches by 840.
 */
final class TestNestedCase1120 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val tables: Map[String, Dataset[Row]] = Map(
    "t" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts(
          "k",
          Array(1, 2, 3, 4, 5, 6, 7, 0),
          Array(true, true, true, true, true, true, true, false),
        ),
        WideInput.nullableInts(
          "v",
          Array(10, 20, 30, 0, 50, 60, 70, 80),
          Array(true, true, true, false, true, true, true, true),
        ),
        WideInput.nullableStrings(
          "g",
          Array("a", "b", "a", "b", "a", "c", "b", "c"),
          Array(true, true, true, true, true, true, true, true),
        ),
      ),
      2,
    ),
    "empty" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts("k", Array.emptyIntArray, Array.emptyBooleanArray),
        WideInput.nullableInts("v", Array.emptyIntArray, Array.emptyBooleanArray),
        WideInput.nullableStrings("g", Array.empty[String], Array.empty[Boolean]),
      ),
      1,
    ),
  )

  private def agree(sql: String, expected: List[Vector[Cell]]): Unit =
    val _ = agreePaths(sql, expected, tables)

  private def same(sql: String, expected: List[Vector[Cell]]): Unit =
    val (rows, _) = samePaths(sql, tables)
    rows shouldBe expected

  private def row(k: Cell, value: Cell): Vector[Cell] = Vector(k, value)

  private val ks: List[Cell] =
    List(
      Cell.Int32(1),
      Cell.Int32(2),
      Cell.Int32(3),
      Cell.Int32(4),
      Cell.Int32(5),
      Cell.Int32(6),
      Cell.Int32(7),
      Cell.Null,
    )

  "a searched case" should "nest two deep" in {
    agree(
      "select k, case when v > 40 then 'big' when v > 15 then 'mid' else 'small' end from t order by k",
      List(
        row(Cell.Int32(1), Cell.Utf8("small")),
        row(Cell.Int32(2), Cell.Utf8("mid")),
        row(Cell.Int32(3), Cell.Utf8("mid")),
        row(Cell.Int32(4), Cell.Utf8("small")),
        row(Cell.Int32(5), Cell.Utf8("big")),
        row(Cell.Int32(6), Cell.Utf8("big")),
        row(Cell.Int32(7), Cell.Utf8("big")),
        row(Cell.Null, Cell.Utf8("big")),
      ),
    )
  }

  "a searched case" should "nest three deep" in {
    agree(
      "select k, case when v > 50 then case when v > 65 then 'huge' else 'big' end " +
        "when v > 15 then case when v = 20 then 'twenty' else 'mid' end else 'small' end from t order by k",
      List(
        row(Cell.Int32(1), Cell.Utf8("small")),
        row(Cell.Int32(2), Cell.Utf8("twenty")),
        row(Cell.Int32(3), Cell.Utf8("mid")),
        row(Cell.Int32(4), Cell.Utf8("small")),
        row(Cell.Int32(5), Cell.Utf8("mid")),
        row(Cell.Int32(6), Cell.Utf8("big")),
        row(Cell.Int32(7), Cell.Utf8("huge")),
        row(Cell.Null, Cell.Utf8("huge")),
      ),
    )
  }

  "a simple case" should "nest inside its own branches" in {
    agree(
      "select k, case g when 'a' then case when v > 25 then 'a-big' else 'a-small' end " +
        "when 'b' then 'b' else 'other' end from t order by k",
      List(
        row(Cell.Int32(1), Cell.Utf8("a-small")),
        row(Cell.Int32(2), Cell.Utf8("b")),
        row(Cell.Int32(3), Cell.Utf8("a-big")),
        row(Cell.Int32(4), Cell.Utf8("b")),
        row(Cell.Int32(5), Cell.Utf8("a-big")),
        row(Cell.Int32(6), Cell.Utf8("other")),
        row(Cell.Int32(7), Cell.Utf8("b")),
        row(Cell.Null, Cell.Utf8("other")),
      ),
    )
  }

  "a simple case" should "nest three deep through a searched case" in {
    agree(
      "select k, case k when 1 then case g when 'a' then 'one-a' else 'one-x' end " +
        "when 2 then case when v > 15 then 'two-big' else 'two-small' end else 'rest' end from t order by k",
      List(
        row(Cell.Int32(1), Cell.Utf8("one-a")),
        row(Cell.Int32(2), Cell.Utf8("two-big")),
        row(Cell.Int32(3), Cell.Utf8("rest")),
        row(Cell.Int32(4), Cell.Utf8("rest")),
        row(Cell.Int32(5), Cell.Utf8("rest")),
        row(Cell.Int32(6), Cell.Utf8("rest")),
        row(Cell.Int32(7), Cell.Utf8("rest")),
        row(Cell.Null, Cell.Utf8("rest")),
      ),
    )
  }

  "a case" should "return a NULL branch for the NULL input" in {
    agree(
      "select k, case when v > 40 then v when v is null then null else 0 end from t order by k",
      List(
        row(Cell.Int32(1), Cell.Int32(0)),
        row(Cell.Int32(2), Cell.Int32(0)),
        row(Cell.Int32(3), Cell.Int32(0)),
        row(Cell.Int32(4), Cell.Null),
        row(Cell.Int32(5), Cell.Int32(50)),
        row(Cell.Int32(6), Cell.Int32(60)),
        row(Cell.Int32(7), Cell.Int32(70)),
        row(Cell.Null, Cell.Int32(80)),
      ),
    )
  }

  "a case" should "not match an equality against NULL" in {
    agree(
      "select k, case when v = null then 'eq-null' when v is null then 'is-null' else 'not-null' end from t order by k",
      ks.zip(
        List(
          "not-null",
          "not-null",
          "not-null",
          "is-null",
          "not-null",
          "not-null",
          "not-null",
          "not-null",
        ).map(Cell.Utf8.apply),
      ).map { case (k, value) => row(k, value) },
    )
    agree(
      "select k, case v when null then 'null-case' else 'other' end from t order by k",
      ks.map(k => row(k, Cell.Utf8("other"))),
    )
  }

  "a case" should "mix Int32 and Int64 branches" in {
    agree(
      "select k, case when v > 40 then v when v > 15 then 10000000000 else 0 end from t order by k",
      List(
        row(Cell.Int32(1), Cell.Int64(0L)),
        row(Cell.Int32(2), Cell.Int64(10000000000L)),
        row(Cell.Int32(3), Cell.Int64(10000000000L)),
        row(Cell.Int32(4), Cell.Int64(0L)),
        row(Cell.Int32(5), Cell.Int64(50L)),
        row(Cell.Int32(6), Cell.Int64(60L)),
        row(Cell.Int32(7), Cell.Int64(70L)),
        row(Cell.Null, Cell.Int64(80L)),
      ),
    )
  }

  "a case" should "mix Int32 and decimal branches" in {
    same(
      "select k, case when v > 40 then v when v > 15 then 1.5 else 0 end from t order by k",
      List(
        row(Cell.Int32(1), Cell.Decimal(11, 1, 0L)),
        row(Cell.Int32(2), Cell.Decimal(11, 1, 15L)),
        row(Cell.Int32(3), Cell.Decimal(11, 1, 15L)),
        row(Cell.Int32(4), Cell.Decimal(11, 1, 0L)),
        row(Cell.Int32(5), Cell.Decimal(11, 1, 500L)),
        row(Cell.Int32(6), Cell.Decimal(11, 1, 600L)),
        row(Cell.Int32(7), Cell.Decimal(11, 1, 700L)),
        row(Cell.Null, Cell.Decimal(11, 1, 800L)),
      ),
    )
  }

  "a case" should "sit inside aggregates" in {
    agree(
      "select count(case when v > 15 then 1 end), sum(case when v > 15 then v else 0 end), count(*) from t",
      List(Vector(Cell.Int64(6), Cell.Int64(310), Cell.Int64(8))),
    )
  }

  "a case" should "be a grouping key" in {
    agree(
      "select case when v > 40 then 'big' else 'small' end as band, count(*) from t group by band order by band",
      List(Vector(Cell.Utf8("big"), Cell.Int64(4)), Vector(Cell.Utf8("small"), Cell.Int64(4))),
    )
  }

  "a nested case" should "be a grouping key" in {
    agree(
      "select case when v > 50 then case when v > 65 then 'huge' else 'big' end else 'rest' end as band, " +
        "count(*) from t group by band order by band",
      List(
        Vector(Cell.Utf8("big"), Cell.Int64(1)),
        Vector(Cell.Utf8("huge"), Cell.Int64(2)),
        Vector(Cell.Utf8("rest"), Cell.Int64(5)),
      ),
    )
  }

  "a case" should "order by a null flag, then the value" in {
    agree(
      "select k, v from t order by case when v is null then 1 else 0 end, v",
      List(
        row(Cell.Int32(1), Cell.Int32(10)),
        row(Cell.Int32(2), Cell.Int32(20)),
        row(Cell.Int32(3), Cell.Int32(30)),
        row(Cell.Int32(5), Cell.Int32(50)),
        row(Cell.Int32(6), Cell.Int32(60)),
        row(Cell.Int32(7), Cell.Int32(70)),
        row(Cell.Null, Cell.Int32(80)),
        row(Cell.Int32(4), Cell.Null),
      ),
    )
  }

  "a case" should "yield NULL when there is no else arm" in {
    agree(
      "select k, case when v > 40 then 'big' when v > 15 then 'mid' end from t order by k",
      List(
        row(Cell.Int32(1), Cell.Null),
        row(Cell.Int32(2), Cell.Utf8("mid")),
        row(Cell.Int32(3), Cell.Utf8("mid")),
        row(Cell.Int32(4), Cell.Null),
        row(Cell.Int32(5), Cell.Utf8("big")),
        row(Cell.Int32(6), Cell.Utf8("big")),
        row(Cell.Int32(7), Cell.Utf8("big")),
        row(Cell.Null, Cell.Utf8("big")),
      ),
    )
  }

  "a nested case" should "yield NULL from an inner branch" in {
    agree(
      "select k, case when v > 40 then case when g = 'a' then 'big-a' else null end else g end from t order by k",
      List(
        row(Cell.Int32(1), Cell.Utf8("a")),
        row(Cell.Int32(2), Cell.Utf8("b")),
        row(Cell.Int32(3), Cell.Utf8("a")),
        row(Cell.Int32(4), Cell.Utf8("b")),
        row(Cell.Int32(5), Cell.Utf8("big-a")),
        row(Cell.Int32(6), Cell.Null),
        row(Cell.Int32(7), Cell.Null),
        row(Cell.Null, Cell.Null),
      ),
    )
  }

  "a case" should "nest in its own condition" in {
    agree(
      "select k, case when case when v > 40 then 1 else 0 end = 1 then 'big' else 'small' end from t order by k",
      List(
        row(Cell.Int32(1), Cell.Utf8("small")),
        row(Cell.Int32(2), Cell.Utf8("small")),
        row(Cell.Int32(3), Cell.Utf8("small")),
        row(Cell.Int32(4), Cell.Utf8("small")),
        row(Cell.Int32(5), Cell.Utf8("big")),
        row(Cell.Int32(6), Cell.Utf8("big")),
        row(Cell.Int32(7), Cell.Utf8("big")),
        row(Cell.Null, Cell.Utf8("big")),
      ),
    )
  }

  "a case" should "publish nothing over an empty input" in {
    agree(
      "select k, case when v > 40 then 'big' else 'small' end from empty order by k",
      List.empty,
    )
  }

  "a case" should "refuse an aggregate in HAVING" in {
    // DuckDB returns (a, 3), (b, 3), (c, 2).
    refused(
      "select g, count(*) from t group by g having count(case when v > 15 then 1 end) > 1 order by g",
      "that function is not supported",
      tables,
    )
  }

  "a case" should "refuse a filter" in {
    // DuckDB returns k = 7 and the NULL-key row.
    refused(
      "select k from t where case when v > 40 then case when v > 65 then true else false end else false end order by k",
      "CASE is not supported",
      tables,
    )
  }

  "a case" should "return boolean branches" in {
    // DuckDB returns true, false, false, true, true, true, true, true (the NULL-key row last).
    // Boolean literal branches bind since 887 (CAST between boolean and text).
    agree(
      "select k, case when v > 40 then true when v > 15 then false else true end from t order by k",
      List(
        row(Cell.Int32(1), Cell.Bool(true)),
        row(Cell.Int32(2), Cell.Bool(false)),
        row(Cell.Int32(3), Cell.Bool(false)),
        row(Cell.Int32(4), Cell.Bool(true)),
        row(Cell.Int32(5), Cell.Bool(true)),
        row(Cell.Int32(6), Cell.Bool(true)),
        row(Cell.Int32(7), Cell.Bool(true)),
        row(Cell.Null, Cell.Bool(true)),
      ),
    )
  }
