package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1044: two- and three-key `LEFT`, `RIGHT` and `FULL OUTER` joins with NULLs in some
 * key columns, residual predicates in ON, filters in WHERE on the null-extended side, and GROUP BY
 * over the result, compared against DuckDB through [[SqlQueryCheck.agreePaths]] (optimize on and
 * off, the row path, and the DuckDB oracle). NULL inner keys, an empty inner input and duplicate
 * inner rows are included.
 *
 * Single-key LEFT joins agree on every path, including a residual inequality in ON, a `WHERE`
 * filter on the null-extended side, GROUP BY and projecting the join key itself. Everything else
 * is refused by name and pinned with `refused`: multi-key ON conditions, residual equality /
 * `is null` predicates in ON, and RIGHT and FULL OUTER joins. Their DuckDB answers are recorded in
 * the assignment's Results; the admitting file `SqlFrom` is reserved until
 * `fix/lead-launch-answers` is merged.
 */
final class TestMultiKeyOuterJoins1044 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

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

  private val leftJoin: List[Vector[Cell]] = List(
    Vector(Cell.Int32(1), Cell.Int32(10)),
    Vector(Cell.Int32(1), Cell.Int32(99)),
    Vector(Cell.Int32(2), Cell.Int32(20)),
    Vector(Cell.Int32(3), Cell.Null),
    Vector(Cell.Int32(4), Cell.Int32(30)),
    Vector(Cell.Int32(5), Cell.Int32(40)),
    Vector(Cell.Int32(6), Cell.Null),
    Vector(Cell.Int32(7), Cell.Int32(15)),
    Vector(Cell.Int32(8), Cell.Int32(25)),
  )

  "a single-key left join" should "null-extend rows without a match" in {
    agree("select s.id, t.w from s left join t on t.k = s.id order by s.id, t.w", leftJoin)
  }

  "a single-key left join" should "project a non-key column" in {
    agree(
      "select s.id, t.x from s left join t on t.k = s.id order by s.id, t.x",
      List(
        Vector(Cell.Int32(1), Cell.Int32(1)),
        Vector(Cell.Int32(1), Cell.Int32(9)),
        Vector(Cell.Int32(2), Cell.Int32(2)),
        Vector(Cell.Int32(3), Cell.Null),
        Vector(Cell.Int32(4), Cell.Int32(4)),
        Vector(Cell.Int32(5), Cell.Int32(5)),
        Vector(Cell.Int32(6), Cell.Null),
        Vector(Cell.Int32(7), Cell.Int32(7)),
        Vector(Cell.Int32(8), Cell.Int32(8)),
      ),
    )
  }

  "a left join with a residual inequality in ON" should "keep the null-extended rows" in {
    agree(
      "select s.id, t.w from s left join t on t.k = s.id and t.w > 10 order by s.id",
      List(
        Vector(Cell.Int32(1), Cell.Int32(99)),
        Vector(Cell.Int32(2), Cell.Int32(20)),
        Vector(Cell.Int32(3), Cell.Null),
        Vector(Cell.Int32(4), Cell.Int32(30)),
        Vector(Cell.Int32(5), Cell.Int32(40)),
        Vector(Cell.Int32(6), Cell.Null),
        Vector(Cell.Int32(7), Cell.Int32(15)),
        Vector(Cell.Int32(8), Cell.Int32(25)),
      ),
    )
  }

  "a left join filtered on the null-extended side" should "keep only the unmatched rows" in {
    agree(
      "select s.id, t.w from s left join t on t.k = s.id where t.w is null order by s.id",
      List(Vector(Cell.Int32(3), Cell.Null), Vector(Cell.Int32(6), Cell.Null)),
    )
  }

  "a left join over group by" should "count null-extended rows" in {
    agree(
      "select s.region, count(*) from s left join t on t.k = s.id group by s.region order by s.region",
      List(Vector(Cell.Utf8("eu"), Cell.Int64(5L)), Vector(Cell.Utf8("us"), Cell.Int64(4L))),
    )
  }

  "a left join over an empty inner input" should "null-extend every row" in {
    agree(
      "select s.id, empty.w from s left join empty on empty.k = s.id order by s.id",
      (1 to 8).map(id => Vector(Cell.Int32(id), Cell.Null)).toList,
    )
  }

  "a two-key left join" should "be refused by name" in {
    // DuckDB returns (1, 1) twice, (4, 4) and nulls for the other ids: only keys
    // whose regions also agree.
    refused(
      "select s.id, t.k from s left join t on t.k = s.id and t.region = s.region order by s.id",
      "JOIN is not supported",
      tables,
    )
  }

  "a two-key right join" should "be refused by name" in {
    // DuckDB returns (1, 1) twice, (4, 4) and (null, 2), (null, 5), (null, 7),
    // (null, 8), (null, null) twice for the inner rows with no outer match.
    refused(
      "select s.id, t.k from s right join t on t.k = s.id and t.region = s.region order by s.id, t.k",
      "JOIN is not supported",
      tables,
    )
  }

  "a two-key full outer join" should "be refused by name" in {
    // DuckDB returns the two-key left-join rows plus (null, 2), (null, 5),
    // (null, 7), (null, 8), (null, null) twice.
    refused(
      "select s.id, t.k from s full outer join t on t.k = s.id and t.region = s.region order by s.id, t.k",
      "JOIN is not supported",
      tables,
    )
  }

  "a three-key full outer join" should "be refused by name" in {
    // DuckDB returns (1, 1), (4, 4) and nulls for the other ids, plus (null, 1),
    // (null, 2), (null, 5), (null, 7), (null, 8) and (null, null) twice.
    refused(
      "select s.id, t.k from s full outer join t on t.k = s.id and t.region = s.region and t.x = s.qty order by s.id, t.k",
      "JOIN is not supported",
      tables,
    )
  }

  "a three-key left join" should "be refused by name" in {
    // DuckDB returns (1, 1), (4, 4) and nulls for the other ids.
    refused(
      "select s.id, t.k from s left join t on t.k = s.id and t.region = s.region and t.x = s.qty order by s.id",
      "JOIN is not supported",
      tables,
    )
  }

  "a right join on one key" should "be refused by name" in {
    // DuckDB returns the single-key left-join rows plus (null, null) twice for the
    // two NULL-keyed inner rows.
    refused(
      "select s.id, t.w from s right join t on t.k = s.id order by s.id, t.w",
      "JOIN is not supported",
      tables,
    )
  }

  "a full outer join on one key" should "be refused by name" in {
    // DuckDB returns the single-key left-join rows plus (null, null) twice for the
    // two NULL-keyed inner rows.
    refused(
      "select s.id, t.w from s full outer join t on t.k = s.id order by s.id, t.w",
      "JOIN is not supported",
      tables,
    )
  }

  "a left join with a residual equality in ON" should "be refused by name" in {
    // DuckDB returns (1, 10), (2, 20), (3, null), (4, 30), (5, 40), (6, null),
    // (7, null), (8, 25): only rows whose amt also equals w.
    refused(
      "select s.id, t.w from s left join t on t.k = s.id and t.w = s.amt order by s.id",
      "JOIN is not supported",
      tables,
    )
  }

  "a left join with an is-null residual in ON" should "be refused by name" in {
    // DuckDB returns (id, null) for every id: the residual matches no row.
    refused(
      "select s.id, t.w from s left join t on t.k = s.id and t.w is null order by s.id",
      "JOIN is not supported",
      tables,
    )
  }

  "a left join with a second key residual" should "be refused by name" in {
    // DuckDB returns (1, 10), (2, 20), (3, null), (4, 30), (5, 40), (6, null),
    // (7, 15), (8, 25).
    refused(
      "select s.id, t.w from s left join t on t.k = s.id and t.x = s.qty order by s.id",
      "JOIN is not supported",
      tables,
    )
  }

  "projecting the join key" should "match DuckDB" in {
    agree(
      "select s.id, t.k from s left join t on t.k = s.id order by s.id, t.k",
      List(
        Vector(Cell.Int32(1), Cell.Int32(1)),
        Vector(Cell.Int32(1), Cell.Int32(1)),
        Vector(Cell.Int32(2), Cell.Int32(2)),
        Vector(Cell.Int32(3), Cell.Null),
        Vector(Cell.Int32(4), Cell.Int32(4)),
        Vector(Cell.Int32(5), Cell.Int32(5)),
        Vector(Cell.Int32(6), Cell.Null),
        Vector(Cell.Int32(7), Cell.Int32(7)),
        Vector(Cell.Int32(8), Cell.Int32(8)),
      ),
    )
  }
