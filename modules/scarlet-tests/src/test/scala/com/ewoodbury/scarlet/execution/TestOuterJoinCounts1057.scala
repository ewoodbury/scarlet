package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1057: `COUNT`, `SUM`, `MIN`/`MAX` and `COALESCE` over the null-extended side of
 * LEFT and FULL joins, grouped by the preserved side, with no matches, all matches and
 * duplicates, compared against DuckDB through [[SqlQueryCheck.agreePaths]] (optimize on and
 * off, the row path, and the DuckDB oracle). NULL inner keys, an empty inner input and
 * duplicate inner rows are included.
 *
 * Single-key LEFT joins agree on every path, including `COALESCE` inside an aggregate and over
 * a residual inequality in ON. Seven shapes are refused by name and pinned with `refused`:
 * FULL and RIGHT joins, a residual equality in ON, and `COALESCE` around an aggregate. Their
 * DuckDB answers are recorded in the assignment's Results; the admitting files (`SqlFrom`,
 * `SqlGroup`) are reserved until `fix/lead-launch-answers` is merged.
 */
final class TestOuterJoinCounts1057 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val tables: Map[String, Dataset[Row]] = Map(
    "s" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2, 3, 4, 5, 6, 7, 8)),
        WideInput.nullableStrings(
          "region",
          Array("eu", "eu", "eu", "us", "us", "us", "us", "eu"),
          Array.fill(8)(true),
        ),
        WideInput.nullableInts(
          "amt",
          Array(10, 20, 0, 30, 40, 5, 15, 25),
          Array(true, true, false, true, true, true, true, true),
        ),
        WideInput.ints("qty", Array(1, 2, 3, 4, 5, 6, 7, 8)),
      ),
      1,
    ),
    "t" -> DatasetPlans.ofColumns(
      Vector(
        // Keys 3 and 6 are NULL; key 1 appears twice.
        WideInput.nullableInts(
          "k",
          Array(1, 2, 3, 4, 5, 6, 7, 8, 1),
          Array(true, true, false, true, true, false, true, true, true),
        ),
        WideInput.nullableInts(
          "w",
          Array(10, 20, 0, 30, 40, 5, 15, 25, 99),
          Array(true, true, false, true, true, false, true, true, true),
        ),
        WideInput.nullableStrings(
          "region",
          Array("eu", "us", "eu", "us", "eu", "us", "eu", "us", "eu"),
          Array(true, true, false, true, true, false, true, true, true),
        ),
        WideInput.ints("x", Array(1, 2, 3, 4, 5, 6, 7, 8, 9)),
      ),
      1,
    ),
    "empty" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts("k", Array.emptyIntArray, Array.emptyBooleanArray),
        WideInput.nullableInts("w", Array.emptyIntArray, Array.emptyBooleanArray),
        WideInput.nullableStrings("region", Array[String](), Array.emptyBooleanArray),
        WideInput.ints("x", Array.emptyIntArray),
      ),
      1,
    ),
  )

  private def agree(sql: String, expected: List[Vector[Cell]]): Unit =
    val _ = agreePaths(sql, expected, tables)

  private val byId: List[Vector[Cell]] = List(
    Vector(Cell.Int32(1), Cell.Int64(2), Cell.Int64(109), Cell.Int32(10), Cell.Int32(99)),
    Vector(Cell.Int32(2), Cell.Int64(1), Cell.Int64(20), Cell.Int32(20), Cell.Int32(20)),
    Vector(Cell.Int32(3), Cell.Int64(0), Cell.Null, Cell.Null, Cell.Null),
    Vector(Cell.Int32(4), Cell.Int64(1), Cell.Int64(30), Cell.Int32(30), Cell.Int32(30)),
    Vector(Cell.Int32(5), Cell.Int64(1), Cell.Int64(40), Cell.Int32(40), Cell.Int32(40)),
    Vector(Cell.Int32(6), Cell.Int64(0), Cell.Null, Cell.Null, Cell.Null),
    Vector(Cell.Int32(7), Cell.Int64(1), Cell.Int64(15), Cell.Int32(15), Cell.Int32(15)),
    Vector(Cell.Int32(8), Cell.Int64(1), Cell.Int64(25), Cell.Int32(25), Cell.Int32(25)),
  )

  "counts over the null-extended side" should "distinguish count(*) from count(col)" in {
    agree(
      "select s.id, count(t.w), sum(t.w), min(t.w), max(t.w) from s left join t on t.k = s.id " +
        "group by s.id order by s.id",
      byId,
    )
  }

  "grouping by the preserved side" should "count null-extended rows" in {
    agree(
      "select s.region, count(*), count(t.w), sum(t.w) from s left join t on t.k = s.id " +
        "group by s.region order by s.region",
      List(
        Vector(Cell.Utf8("eu"), Cell.Int64(5), Cell.Int64(4), Cell.Int64(154)),
        Vector(Cell.Utf8("us"), Cell.Int64(4), Cell.Int64(3), Cell.Int64(85)),
      ),
    )
  }

  "a plain count(*) by region" should "match the join multiplicity" in {
    agree(
      "select s.region, count(*) from s left join t on t.k = s.id group by s.region order by s.region",
      List(Vector(Cell.Utf8("eu"), Cell.Int64(5)), Vector(Cell.Utf8("us"), Cell.Int64(4))),
    )
  }

  "coalesce over a null-extended row" should "fall back per row" in {
    agree(
      "select s.id, coalesce(t.w, -1) from s left join t on t.k = s.id order by s.id, t.w",
      List(
        Vector(Cell.Int32(1), Cell.Int32(10)),
        Vector(Cell.Int32(1), Cell.Int32(99)),
        Vector(Cell.Int32(2), Cell.Int32(20)),
        Vector(Cell.Int32(3), Cell.Int32(-1)),
        Vector(Cell.Int32(4), Cell.Int32(30)),
        Vector(Cell.Int32(5), Cell.Int32(40)),
        Vector(Cell.Int32(6), Cell.Int32(-1)),
        Vector(Cell.Int32(7), Cell.Int32(15)),
        Vector(Cell.Int32(8), Cell.Int32(25)),
      ),
    )
  }

  "coalesce inside an aggregate" should "keep null-extended rows in the sum" in {
    agree(
      "select s.id, count(t.w), sum(coalesce(t.w, 0)) from s left join t on t.k = s.id " +
        "group by s.id order by s.id",
      byId.collect {
        case Vector(id, count, sum, _, _) =>
          Vector(id, count, if count == Cell.Int64(0) then Cell.Int64(0) else sum)
      },
    )
  }

  "coalesce inside an aggregate by region" should "add the fallback for every null row" in {
    agree(
      "select s.region, count(t.w), sum(coalesce(t.w, 100)) from s left join t on t.k = s.id " +
        "group by s.region order by s.region",
      List(
        Vector(Cell.Utf8("eu"), Cell.Int64(4), Cell.Int64(254)),
        Vector(Cell.Utf8("us"), Cell.Int64(3), Cell.Int64(185)),
      ),
    )
  }

  "counts over an empty inner input" should "null-extend every preserved row" in {
    agree(
      "select s.region, count(*), count(empty.w), sum(empty.w) from s left join empty " +
        "on empty.k = s.id group by s.region order by s.region",
      List(
        Vector(Cell.Utf8("eu"), Cell.Int64(4), Cell.Int64(0), Cell.Null),
        Vector(Cell.Utf8("us"), Cell.Int64(4), Cell.Int64(0), Cell.Null),
      ),
    )
  }

  "a residual inequality in ON" should "keep the null-extended rows" in {
    agree(
      "select s.id, count(t.w), sum(t.w) from s left join t on t.k = s.id and t.w > 10 " +
        "group by s.id order by s.id",
      List(
        Vector(Cell.Int32(1), Cell.Int64(1), Cell.Int64(99)),
        Vector(Cell.Int32(2), Cell.Int64(1), Cell.Int64(20)),
        Vector(Cell.Int32(3), Cell.Int64(0), Cell.Null),
        Vector(Cell.Int32(4), Cell.Int64(1), Cell.Int64(30)),
        Vector(Cell.Int32(5), Cell.Int64(1), Cell.Int64(40)),
        Vector(Cell.Int32(6), Cell.Int64(0), Cell.Null),
        Vector(Cell.Int32(7), Cell.Int64(1), Cell.Int64(15)),
        Vector(Cell.Int32(8), Cell.Int64(1), Cell.Int64(25)),
      ),
    )
  }

  "ungrouped counts" should "see every join row" in {
    agree(
      "select count(*), count(t.w), sum(t.w) from s left join t on t.k = s.id",
      List(Vector(Cell.Int64(9), Cell.Int64(7), Cell.Int64(239))),
    )
  }

  "a full outer join by id" should "be refused by name" in {
    // DuckDB returns the eight by-id rows plus (null, 0, null, null, null).
    refused(
      "select s.id, count(t.w), sum(t.w), min(t.w), max(t.w) from s full outer join t " +
        "on t.k = s.id group by s.id order by s.id",
      "JOIN is not supported",
      tables,
    )
  }

  "a full outer join by region" should "be refused by name" in {
    // DuckDB returns (eu, 5, 4, 154), (us, 4, 3, 85) and (null, 2, 0, null).
    refused(
      "select s.region, count(*), count(t.w), sum(t.w) from s full outer join t " +
        "on t.k = s.id group by s.region order by s.region",
      "JOIN is not supported",
      tables,
    )
  }

  "a right join by id" should "be refused by name" in {
    // DuckDB returns the six matched rows and (null, 0, null).
    refused(
      "select s.id, count(t.w), sum(t.w) from s right join t on t.k = s.id " +
        "group by s.id order by s.id",
      "JOIN is not supported",
      tables,
    )
  }

  "a residual equality in ON" should "be refused by name" in {
    // DuckDB returns (1, 1, 10), (2, 1, 20), (3, 0, null), (4, 1, 30), (5, 1, 40),
    // (6, 0, null), (7, 1, 15), (8, 1, 25).
    refused(
      "select s.id, count(t.w), sum(t.w) from s left join t on t.k = s.id and t.w = s.amt " +
        "group by s.id order by s.id",
      "JOIN is not supported",
      tables,
    )
  }

  "coalesce around an ungrouped aggregate" should "be refused by name" in {
    // DuckDB returns 0 (no w exceeds 100).
    refused(
      "select coalesce(sum(t.w), 0) from s left join t on t.k = s.id and t.w > 100",
      "that function is not supported",
      tables,
    )
  }

  "coalesce around a grouped aggregate" should "be refused by name" in {
    // DuckDB returns the by-id sums, with -1 for ids 3 and 6.
    refused(
      "select s.id, coalesce(sum(t.w), -1) from s left join t on t.k = s.id " +
        "group by s.id order by s.id",
      "a grouped select lists the keys",
      tables,
    )
  }

  "coalesce around a grouped count" should "be refused by name" in {
    // DuckDB returns the by-id counts: 2, 1, 0, 1, 1, 0, 1, 1.
    refused(
      "select s.id, coalesce(count(t.w), 0) from s left join t on t.k = s.id " +
        "group by s.id order by s.id",
      "a grouped select lists the keys",
      tables,
    )
  }
