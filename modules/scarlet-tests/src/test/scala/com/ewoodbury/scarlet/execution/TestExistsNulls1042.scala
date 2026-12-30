package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1042: correlated `EXISTS` and `NOT EXISTS` with NULL correlation keys, extra residual
 * predicates, inside OR, combined with GROUP BY and in derived tables, compared against DuckDB
 * through [[SqlQueryCheck.agreePaths]] (optimize on and off, the row path, and the DuckDB oracle).
 * NULLs in the inner key, an empty inner input and duplicate inner rows are included.
 *
 * No probe query returns a wrong answer. Eight shapes are refused by name and pinned with
 * `refused`: string correlation keys, `EXISTS` outside a plain WHERE predicate (select list, OR,
 * HAVING), derived tables, and EXISTS without exactly one outer column. Their DuckDB answers are
 * recorded in the assignment's Results; the admitting files (`SqlExists`, `SqlFrom`,
 * `SqlSubquery`) are reserved until `fix/lead-launch-answers` is merged.
 */
final class TestExistsNulls1042 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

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
      ),
      1,
    ),
    "empty" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts("k", Array.emptyIntArray, Array.emptyBooleanArray),
        WideInput.nullableInts("w", Array.emptyIntArray, Array.emptyBooleanArray),
        WideInput.nullableStrings("region", Array[String](), Array.emptyBooleanArray),
      ),
      1,
    ),
  )

  private def agree(sql: String, expected: List[Vector[Cell]]): Unit =
    val _ = agreePaths(sql, expected, tables)

  private val matched: List[Vector[Cell]] =
    List(1, 2, 4, 5, 7, 8).map(id => Vector(Cell.Int32(id)))

  "exists on a nullable key" should "match only present keys" in {
    agree(
      "select s.id from s where exists (select 1 from t where t.k = s.id) order by s.id",
      matched,
    )
  }

  "not exists on a nullable key" should "match only the NULL-keyed rows" in {
    agree(
      "select s.id from s where not exists (select 1 from t where t.k = s.id) order by s.id",
      List(Vector(Cell.Int32(3)), Vector(Cell.Int32(6))),
    )
  }

  "exists with a residual predicate" should "require the residual too" in {
    agree(
      "select s.id from s where exists (select 1 from t where t.k = s.id and t.w > 15) order by s.id",
      List(1, 2, 4, 5, 8).map(id => Vector(Cell.Int32(id))),
    )
  }

  "exists with a null residual" should "match nothing when the keyed row is present" in {
    // The rows keyed 3 and 6 have NULL w but their keys are NULL, so no row satisfies both.
    agree(
      "select s.id from s where exists (select 1 from t where t.k = s.id and t.w is null) order by s.id",
      List.empty,
    )
  }

  "exists with two residual predicates" should "require both" in {
    agree(
      "select s.id from s where exists (select 1 from t where t.k = s.id and t.w > 5 and t.w < 100) order by s.id",
      matched,
    )
  }

  "not exists with a null residual" should "match every row" in {
    agree(
      "select s.id from s where not exists (select 1 from t where t.k = s.id and t.w is null) order by s.id",
      (1 to 8).map(id => Vector(Cell.Int32(id))).toList,
    )
  }

  "exists combined with group by" should "filter before grouping" in {
    agree(
      "select region, count(*) from s where exists (select 1 from t where t.k = s.id) " +
        "group by region order by region",
      List(Vector(Cell.Utf8("eu"), Cell.Int64(3L)), Vector(Cell.Utf8("us"), Cell.Int64(3L))),
    )
  }

  "exists over an empty inner input" should "match nothing" in {
    agree(
      "select s.id from s where exists (select 1 from empty where empty.k = s.id) order by s.id",
      List.empty,
    )
  }

  "not exists correlated on another key" should "match the rows without a key" in {
    agree(
      "select s.id from s where not exists (select 1 from t where t.k = s.qty) order by s.id",
      List(Vector(Cell.Int32(3)), Vector(Cell.Int32(6))),
    )
  }

  "exists with an impossible residual" should "match nothing" in {
    agree(
      "select s.id from s where exists (select 1 from t where t.k = s.id and t.w > 100) order by s.id",
      List.empty,
    )
  }

  "exists on a string key" should "be refused by name" in {
    // DuckDB returns all 8 ids: both regions occur in t.
    refused(
      "select s.id from s where exists (select 1 from t where t.region = s.region) order by s.id",
      "a join key must be an int",
      tables,
    )
  }

  "exists inside an or" should "be refused by name" in {
    // DuckDB returns 1, 2, 4, 5, 7, 8 (the qty > 6 rows are already matched).
    refused(
      "select s.id from s where exists (select 1 from t where t.k = s.id) or s.qty > 6 order by s.id",
      "EXISTS is not supported",
      tables,
    )
  }

  "exists in a derived table" should "be refused by name" in {
    // DuckDB returns 1, 2, 4, 5, 7, 8 with has = true.
    refused(
      "select id, has from (select s.id as id, exists (select 1 from t where t.k = s.id) as has from s) " +
        "where has order by id",
      "a parenthesized query is not supported",
      tables,
    )
  }

  "exists in the select list" should "be refused by name" in {
    // DuckDB returns all 8 ids, true for 1, 2, 4, 5, 7, 8 and false for 3 and 6.
    refused(
      "select s.id, exists (select 1 from t where t.k = s.id) as has from s order by s.id",
      "EXISTS is not supported",
      tables,
    )
  }

  "exists in having" should "be refused by name" in {
    // DuckDB returns (eu, 4), (us, 4): both regions occur in t.
    refused(
      "select region, count(*) from s group by region " +
        "having exists (select 1 from t where t.region = s.region) order by region",
      "EXISTS is not supported",
      tables,
    )
  }

  "exists correlated on a null literal" should "be refused by name" in {
    // DuckDB returns no rows.
    refused(
      "select s.id from s where exists (select 1 from t where t.k = null) order by s.id",
      "exists needs one outer column",
      tables,
    )
  }

  "uncorrelated exists" should "be refused by name" in {
    // DuckDB returns no rows (no w exceeds 100).
    refused(
      "select s.id from s where exists (select 1 from t where t.w > 100) order by s.id",
      "exists needs one outer column",
      tables,
    )
  }

  "exists with two outer columns" should "be refused by name" in {
    // DuckDB returns 1, 2, 4, 5, 7, 8 (qty equals id in this input).
    refused(
      "select s.id from s where exists (select 1 from t where t.k = s.id or t.k = s.qty) order by s.id",
      "exists needs one outer column",
      tables,
    )
  }
