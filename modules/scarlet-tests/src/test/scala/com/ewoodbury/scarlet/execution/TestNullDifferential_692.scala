package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * NULLs through grouping, joins, and filters: the same SQL on the columnar path and the row
 * path must produce the same sorted rows. Tables carry NULL keys and values, empty strings,
 * duplicate keys, and `Long.MinValue`/`Long.MaxValue` in the key and min/max columns.
 */
class TestNullDifferential_692 extends AnyFlatSpec with Matchers with SqlBatch:

  private val t: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableLongs(
          "k",
          Array(1L, 1L, 2L, 0L, Long.MinValue, Long.MaxValue, 3L),
          Array(true, true, true, false, true, true, true),
        ),
        WideInput.nullableStrings(
          "s",
          Array("a", "b", "a", "", "c", "d", "a"),
          Array(true, true, true, true, true, false, true),
        ),
        WideInput.nullableLongs(
          "v",
          Array(10L, 20L, 0L, 5L, 42L, -42L, 7L),
          Array(true, true, false, true, true, true, true),
        ),
        WideInput.nullableLongs(
          "w",
          Array(Long.MinValue, Long.MaxValue, 0L, 0L, 42L, -42L, 7L),
          Array(true, true, true, false, true, true, true),
        ),
        WideInput.nullableDoubles(
          "d",
          Array(1.5, 0.0, 2.5, 3.5, 0.0, 4.5, 5.5),
          Array(true, false, true, true, false, true, true),
        ),
      ),
      2,
    )

  private val empty: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableLongs("k", Array.emptyLongArray, Array.emptyBooleanArray),
        WideInput.nullableStrings("s", Array.empty[String], Array.emptyBooleanArray),
        WideInput.nullableLongs("v", Array.emptyLongArray, Array.emptyBooleanArray),
      ),
      2,
    )

  private val single: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableLongs("k", Array(9L), Array(true)),
        WideInput.nullableStrings("s", Array(""), Array(true)),
        WideInput.nullableLongs("v", Array(3L), Array(true)),
      ),
      1,
    )

  private val a: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableLongs(
          "k",
          Array(1L, 2L, 0L, Long.MinValue),
          Array(true, true, false, true),
        ),
        WideInput.nullableLongs("v", Array(10L, 20L, 30L, 40L), Array(true, true, true, true)),
      ),
      2,
    )

  private val b: Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableLongs(
          "k",
          Array(1L, 1L, 3L, 0L, Long.MinValue),
          Array(true, true, true, false, true),
        ),
        WideInput.nullableLongs("p", Array(100L, 200L, 300L, 400L, 500L), Array.fill(5)(true)),
      ),
      2,
    )

  private val bothTables: Map[String, Dataset[Row]] = Map("a" -> a, "b" -> b)

  "GROUP BY one key" should "agree on counts, sums, min/max, and avg over NULLs and extremes" in {
    agree(
      "SELECT k, COUNT(*), COUNT(s), COUNT(v), SUM(v), MIN(w), MAX(w), AVG(d) FROM t GROUP BY k",
      Map("t" -> t),
    )
  }

  "GROUP BY two keys" should "agree on NULL and empty-string key combinations" in {
    agree(
      "SELECT k, s, COUNT(*), SUM(v), COUNT(v) FROM t GROUP BY k, s",
      Map("t" -> t),
    )
  }

  "inner join on NULL keys" should "agree and never match NULL to NULL" in {
    agree("SELECT a.k, a.v, b.p FROM a JOIN b ON a.k = b.k", bothTables)
  }

  "left join on NULL keys" should "agree, keeping unmatched probes with NULL payload" in {
    agree("SELECT a.k, a.v, b.p FROM a LEFT JOIN b ON a.k = b.k", bothTables)
  }

  "IS NULL filters" should "agree for string and value columns" in {
    agree("SELECT k, v FROM t WHERE s IS NULL", Map("t" -> t))
    agree("SELECT k, v FROM t WHERE v IS NULL", Map("t" -> t))
  }

  "inequality and IN filters" should "agree and exclude NULLs" in {
    agree("SELECT k, v FROM t WHERE k <> 1", Map("t" -> t))
    agree("SELECT k, v FROM t WHERE k IN (1, 3)", Map("t" -> t))
    agree("SELECT k, s FROM t WHERE s <> 'a'", Map("t" -> t))
  }

  "LIKE filters" should "agree on patterns, empty strings, and NULLs" in {
    agree("SELECT k, s FROM t WHERE s LIKE 'a%'", Map("t" -> t))
    agree("SELECT k, s FROM t WHERE s LIKE ''", Map("t" -> t))
    agree("SELECT k, s FROM t WHERE s LIKE '%'", Map("t" -> t))
  }

  "ORDER BY ... LIMIT" should "agree with NULLs present and a deterministic prefix" in {
    agree("SELECT k, v FROM t ORDER BY v LIMIT 3", Map("t" -> t))
    agree("SELECT k, v FROM t ORDER BY v DESC LIMIT 2", Map("t" -> t))
  }

  "COUNT(DISTINCT)" should "agree and skip NULLs (one distinct count per group)" in {
    // SqlGroup refuses more than one distinct count per group on both paths, so each
    // query below asks for exactly one.
    agree("SELECT COUNT(DISTINCT s) FROM t", Map("t" -> t))
    agree("SELECT COUNT(DISTINCT k) FROM t", Map("t" -> t))
    agree("SELECT k, COUNT(DISTINCT v) FROM t GROUP BY k", Map("t" -> t))
  }

  "empty tables" should "agree on aggregates and grouped queries" in {
    agree("SELECT COUNT(*), COUNT(s), SUM(v) FROM empty", Map("empty" -> empty))
    agree("SELECT k, COUNT(*) FROM empty GROUP BY k", Map("empty" -> empty))
  }

  "single-row tables" should "agree on aggregates over one row" in {
    agree("SELECT COUNT(*), COUNT(s), SUM(v), AVG(v) FROM single", Map("single" -> single))
    agree("SELECT k, COUNT(*) FROM single GROUP BY k", Map("single" -> single))
  }

  private def agree(sql: String, input: Map[String, Dataset[Row]]): Unit =
    val columnar = rows(run(sql, input, columnar = true))
    val plain = rows(run(sql, input, columnar = false))
    columnar.sorted shouldBe plain.sorted

  private def run(sql: String, input: Map[String, Dataset[Row]], columnar: Boolean): QueryResult =
    EngineConfig.set(base.copy(columnarExecution = columnar))
    Sql.run(sql, input)

  private def rows(result: QueryResult): Vector[String] =
    result match
      case QueryResult.Value(Some(value), _) => Vector(value.toString)
      case QueryResult.Value(None, _) => Vector("null")
      case QueryResult.Rows(rows) =>
        rows.collect().toVector.map { row =>
          row.cells
            .map {
              case Cell.Int32(value) => value.toString
              case Cell.Int64(value) => value.toString
              case Cell.Float64(value) => value.toString
              case Cell.Float32(value) => value.toString
              case Cell.Utf8(value) => value
              case Cell.Null => "null"
              case other => fail(s"unexpected cell $other")
            }
            .mkString(",")
        }
      case other => fail(s"expected rows, got $other")
