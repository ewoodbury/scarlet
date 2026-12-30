package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, Row}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1148: grouped aggregates and joins over tables larger than 131,072 rows. Every query
 * is checked on all paths and against the DuckDB oracle with [[SqlQueryCheck.duckPaths]]. The
 * fixture has 200,000 rows with NULLs in `v`, `s`, and `flag`, duplicate values in `v`, and a
 * second 200,000-row table `t2` for large-large joins. Shapes that Scarlet cannot answer are
 * pinned as pending with DuckDB's expected result noted in the Results on the assignment.
 */
final class TestLargeTableAggregatesJoins1148 extends AnyFlatSpec with SqlQueryCheck:

  private val count = 200_000

  private val ids = Array.tabulate(count)(i => i + 1)
  private val values = Array.tabulate(count)(i => if i % 7 == 0 then 0 else i % 1000)
  private val valuePresent = Array.tabulate(count)(i => i % 11 != 0)
  private val widths = Array.tabulate(count)(i => i.toLong * 3L - 5L)
  private val names = Array.tabulate(count)(i => s"row-${i % 50}")
  private val namePresent = Array.tabulate(count)(i => i % 13 != 0)
  private val flags = Array.tabulate(count)(i => i % 2 == 0)
  private val flagPresent = Array.tabulate(count)(i => i % 17 != 0)

  private val big: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", ids),
      WideInput.nullableInts("v", values, valuePresent),
      WideInput.longs("w", widths),
      WideInput.nullableStrings("s", names, namePresent),
      WideInput.nullableBools("flag", flags, flagPresent),
    ),
    1,
  )

  private val big2: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", ids),
      WideInput.strings("label", Array.tabulate(count)(i => s"label-${i % 10}")),
    ),
    1,
  )

  private val empty: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array.empty[Int]),
      WideInput.nullableInts("v", Array.empty[Int], Array.empty[Boolean]),
      WideInput.longs("w", Array.empty[Long]),
      WideInput.nullableStrings("s", Array.empty[String], Array.empty[Boolean]),
      WideInput.nullableBools("flag", Array.empty[Boolean], Array.empty[Boolean]),
    ),
    1,
  )

  private val input: Map[String, Dataset[Row]] = Map("t" -> big, "t2" -> big2, "te" -> empty)

  /**
   * An ungrouped single aggregate answers as a scalar `Long`, not rows; compare it with DuckDB.
   */
  private def scalarDuck(sql: String): Unit =
    val actual = Sql.run(sql, input) match
      case QueryResult.Value(Some(value), _) => Cell.Int64(value)
      case other => fail(s"expected a scalar value for $sql, got $other")
    DuckConformance.query(sql, input) shouldBe List(Vector(actual))

  "count over the whole table" should "match DuckDB" in {
    scalarDuck("select count(*) from t")
    scalarDuck("select count(v) from t")
    scalarDuck("select count(*) from t where v > 500")
  }

  "sum over the whole table" should "match DuckDB" in {
    scalarDuck("select sum(w) from t")
    scalarDuck("select sum(v) from t where v > 500")
  }

  "min and max with NULLs" should "match DuckDB" in {
    duckPaths("select min(v), max(v), min(w), max(w) from t", input)
  }

  "group by a string key" should "match DuckDB" in {
    duckPaths("select s, count(*) from t group by s order by s", input)
    duckPaths("select s, sum(w), min(v), max(v) from t group by s order by s", input)
  }

  "group by a boolean key" should "match DuckDB" in {
    // Pending: `group key Bool is not supported` in SqlConvert.checkKeyKind.
    pending
  }

  "group by a value key with many groups" should "match DuckDB" in {
    duckPaths("select v, count(*) from t group by v order by v limit 50", input)
  }

  "grouped aggregates ordered and limited" should "match DuckDB" in {
    duckPaths("select s, count(*) as c from t group by s order by c desc, s limit 5", input)
  }

  "grouped aggregates with HAVING" should "match DuckDB" in {
    duckPaths("select s, count(*) as c from t group by s having count(*) > 3000 order by s", input)
  }

  "distinct values" should "match DuckDB" in {
    duckPaths("select distinct s from t order by s", input)
    duckPaths("select distinct v from t order by v limit 50", input)
  }

  "join two large tables then aggregate" should "match DuckDB" in {
    duckPaths(
      "select t2.label, count(*) from t join t2 on t.id = t2.id group by t2.label order by t2.label",
      input,
    )
    duckPaths(
      "select t2.label, sum(t.w) from t join t2 on t.id = t2.id where t.v > 500 group by t2.label order by t2.label",
      input,
    )
  }

  "aggregates on an empty table" should "match DuckDB" in {
    scalarDuck("select count(*) from te")
    duckPaths("select count(v), sum(w), min(v), max(v) from te", input)
    duckPaths("select s, count(*) from te group by s order by s", input)
  }
