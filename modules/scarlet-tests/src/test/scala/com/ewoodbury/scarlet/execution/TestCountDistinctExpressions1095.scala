package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1095: `COUNT(DISTINCT expr)` and `SUM(DISTINCT expr)` on computed expressions —
 * arithmetic, `CASE` and string functions — grouped and global, after inner and left joins, with
 * `NULL`s. Plain-column distinct counts were covered in 1030 (where `SUM`/`AVG(DISTINCT)` are
 * pinned refusals); this suite takes the computed-expression and join forms. Every query runs
 * through [[SqlQueryCheck.agreePaths]] except pinned refusals.
 */
final class TestCountDistinctExpressions1095 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val t: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 2, 3, 4, 5, 6, 7, 8)),
      WideInput.nullableInts(
        "k",
        Array(1, 1, 2, 2, 3, 0, 4, 1),
        Array(true, true, true, true, true, false, true, true),
      ),
      WideInput.ints("v", Array(10, 20, 5, 15, 100, 7, 50, 30)),
      WideInput.nullableStrings(
        "name",
        Array("apple", "Apple", "banana", "Banana", "cherry", "cherry", "date", "x"),
        Array(true, true, true, true, true, true, true, false),
      ),
    ),
    2,
  )

  private val u: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 2, 3, 4)),
      WideInput.ints("k", Array(1, 2, 3, 1)),
      WideInput.ints("w", Array(100, 200, 300, 400)),
    ),
    2,
  )

  private val tables: Map[String, Dataset[Row]] = Map("t" -> t, "u" -> u)

  private def scalarLong(sql: String, expected: Long): Unit =
    scalarLongOn(sql, expected, tables)

  private def scalarLongOn(
      sql: String,
      expected: Long,
      input: Map[String, Dataset[Row]],
  ): Unit =
    val saved = EngineConfig.get
    try
      List((true, true), (false, true), (true, false)).foreach { case (optimize, columnar) =>
        EngineConfig.set(saved.copy(optimize = optimize, columnarExecution = columnar))
        Sql.run(sql, input) match
          case QueryResult.Value(Some(value: Number), _) => value.longValue() shouldBe expected
          case other => fail(s"expected a scalar value, got $other")
      }
    finally EngineConfig.set(saved)
    DuckConformance.query(sql, input, Set.empty) shouldBe List(Vector(Cell.Int64(expected)))

  "a plain distinct count" should "skip the null key" in {
    scalarLong("select count(distinct k) from t", 4L)
  }

  "an arithmetic distinct count" should "count the computed values" in {
    scalarLong("select count(distinct k + 1) from t", 4L)
    // `/` divides as a float, but `distinct` over a Float64 expression is not supported yet
    // (DuckDB counts 8 distinct quotients). Pinned refusal until Float64 distinct lands.
    refused(
      "select count(distinct v / 10) from t",
      "distinct of Float64 is not supported",
      tables,
    )
  }

  "a case distinct count" should "count the computed flags" in {
    scalarLong("select count(distinct case when v > 20 then 1 else 0 end) from t", 2L)
  }

  "a string function distinct count" should "fold case" in {
    scalarLong("select count(distinct upper(name)) from t", 4L)
  }

  "a length distinct count" should "count the lengths" in {
    scalarLong("select count(distinct length(name)) from t", 3L)
  }

  "a grouped distinct count" should "count per key" in {
    agreePaths(
      "select k, count(distinct v) from t group by k order by k asc nulls last",
      List(
        Vector(Cell.Int32(1), Cell.Int64(3L)),
        Vector(Cell.Int32(2), Cell.Int64(2L)),
        Vector(Cell.Int32(3), Cell.Int64(1L)),
        Vector(Cell.Int32(4), Cell.Int64(1L)),
        Vector(Cell.Null, Cell.Int64(1L)),
      ),
      tables,
    )
  }

  "a grouped case distinct count" should "count the flags per key" in {
    agreePaths(
      "select k, count(distinct case when v > 20 then 1 else 0 end) from t group by k order by k asc nulls last",
      List(
        Vector(Cell.Int32(1), Cell.Int64(2L)),
        Vector(Cell.Int32(2), Cell.Int64(1L)),
        Vector(Cell.Int32(3), Cell.Int64(1L)),
        Vector(Cell.Int32(4), Cell.Int64(1L)),
        Vector(Cell.Null, Cell.Int64(1L)),
      ),
      tables,
    )
  }

  "a grouped by name distinct count" should "count per string key" in {
    agreePaths(
      "select name, count(distinct v) from t group by name order by name asc nulls last",
      List(
        Vector(Cell.Utf8("Apple"), Cell.Int64(1L)),
        Vector(Cell.Utf8("Banana"), Cell.Int64(1L)),
        Vector(Cell.Utf8("apple"), Cell.Int64(1L)),
        Vector(Cell.Utf8("banana"), Cell.Int64(1L)),
        Vector(Cell.Utf8("cherry"), Cell.Int64(2L)),
        Vector(Cell.Utf8("date"), Cell.Int64(1L)),
        Vector(Cell.Null, Cell.Int64(1L)),
      ),
      tables,
    )
  }

  "a distinct count after an inner join" should "see only the joined keys" in {
    scalarLong("select count(distinct t.k) from t join u on u.k = t.k", 3L)
    scalarLong("select count(distinct t.name) from t join u on u.k = t.k", 5L)
  }

  "a distinct count after a left join" should "keep the unmatched keys" in {
    scalarLong("select count(distinct t.k) from t left join u on u.k = t.k", 4L)
    // Left join keeps the unmatched `date` (id 7) and the NULL name (id 8) row: distinct
    // non-null names are apple, Apple, banana, Banana, cherry, date = 6.
    scalarLong("select count(distinct t.name) from t left join u on u.k = t.k", 6L)
  }

  "a grouped distinct count after an inner join" should "count per joined key" in {
    // u.k = 1 joins apple / Apple (NULL name on id 8 excluded), 2 joins banana / Banana,
    // 3 joins cherry.
    agreePaths(
      "select u.k, count(distinct t.name) from t join u on u.k = t.k group by u.k order by u.k",
      List(
        Vector(Cell.Int32(1), Cell.Int64(2L)),
        Vector(Cell.Int32(2), Cell.Int64(2L)),
        Vector(Cell.Int32(3), Cell.Int64(1L)),
      ),
      tables,
    )
  }

  "a distinct count after a join over empty and repeated text" should "count each value once" in {
    // w: k=1 -> "", "x"; k=2 -> "". The u.k = 1 duplicate doubles the first two rows, and
    // the empty string is a real distinct value, not a null.
    val w: Dataset[Row] = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array(1, 1, 2)),
        WideInput.nullableStrings(
          "name",
          Array("", "x", ""),
          Array(true, true, true),
        ),
      ),
      1,
    )
    val joined = Map("w" -> w, "u" -> u)
    scalarLongOn("select count(distinct w.name) from w join u on u.k = w.k", 2L, joined)
    agreePaths(
      "select w.k, count(distinct w.name) from w join u on u.k = w.k group by w.k order by w.k",
      List(
        Vector(Cell.Int32(1), Cell.Int64(2L)),
        Vector(Cell.Int32(2), Cell.Int64(1L)),
      ),
      joined,
    )
  }

  "a distinct count over an empty filter" should "be zero" in {
    scalarLong("select count(distinct v) from t where v > 1000", 0L)
  }

  "a doubled distinct count" should "count the computed values once" in {
    scalarLong("select count(distinct k * 2) from t", 4L)
  }

  "a sum distinct" should "stay refused by name: a distinct sum of a column" in {
    // DuckDB returns 237 (10 + 20 + 5 + 15 + 100 + 7 + 50 + 30). SqlConvert takes no
    // `sum(distinct)`; pinned in 1030 as well.
    refused("select sum(distinct v) from t", "sum(distinct) is not supported", tables)
  }

  "a sum distinct over an expression" should "stay refused by name" in {
    // DuckDB returns 20 (1 + 2 + 0 + 1 + 10 + 0 + 5 + 3). SqlConvert takes no `sum(distinct)`.
    refused("select sum(distinct v / 10) from t", "sum(distinct) is not supported", tables)
  }

  "an average distinct" should "stay refused by name" in {
    // DuckDB returns 29.625. SqlConvert takes no `avg(distinct)`; pinned in 1030 as well.
    refused("select avg(distinct v) from t", "avg(distinct) is not supported", tables)
  }
