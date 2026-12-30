package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1297: VALUES lists joined to tables. Every query is checked on all paths and against
 * the DuckDB oracle with [[SqlQueryCheck.duckPaths]]. The table `t` has an INT `id`; the table `b`
 * has a BIGINT `id`, for the int-VALUES-to-BIGINT-column case, which Scarlet refuses (see the
 * pending test). Shapes that Scarlet cannot answer are pinned as pending with DuckDB's expected
 * result noted in the Results on the assignment.
 */
final class TestDifferentialValuesJoins1297 extends AnyFlatSpec with SqlQueryCheck:

  private val t: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 2, 3, 4, 5, 6)),
      WideInput.strings("name", Array("one", "two", "three", "four", "five", "six")),
    ),
    1,
  )

  private val b: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.longs("id", Array(1L, 2L, 3L, 4L, 5L, 6L)),
      WideInput.strings("name", Array("one", "two", "three", "four", "five", "six")),
    ),
    1,
  )

  private val empty: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array.empty[Int]),
      WideInput.strings("name", Array.empty[String]),
    ),
    1,
  )

  private val input: Map[String, Dataset[Row]] = Map("t" -> t, "b" -> b, "te" -> empty)

  "a table joined to a values list" should "match DuckDB" in {
    duckPaths(
      "select t.id, v.w from t join (values (1, 10), (2, null), (2, 20)) as v(k, w) on t.id = v.k order by t.id, v.w",
      input,
    )
  }

  "a left join from the table to values" should "keep unmatched rows" in {
    duckPaths(
      "select t.id, t.name, v.w from t left join (values (1, 10), (3, 30)) v(k, w) on t.id = v.k order by t.id",
      input,
    )
  }

  "a values list left joined to a table" should "keep unmatched rows" in {
    duckPaths(
      "select v.k, t.name from (values (1), (2), (9)) v(k) left join t on t.id = v.k order by v.k",
      input,
    )
  }

  "a reversed select order" should "match DuckDB" in {
    duckPaths(
      "select v.w, t.id from t join (values (2, 20), (1, 10)) v(k, w) on t.id = v.k order by t.id",
      input,
    )
  }

  "int values joined to a bigint column" should "match DuckDB" in {
    // Pending: joining a BIGINT table column to int VALUES keys fails with
    // "Join could not be lowered onto Executor". DuckDB returns (1, 10), (2, 20).
    pending
  }

  "a long value in the values list" should "match DuckDB" in {
    duckPaths(
      "select t.id, v.w from t join (values (1, 10000000000), (2, 20)) v(k, w) on t.id = v.k order by t.id",
      input,
    )
  }

  "aggregation over joined values" should "match DuckDB" in {
    duckPaths(
      "select v.k, count(*) from t join (values (1, 10), (2, 20), (2, 30)) v(k, w) on t.id = v.k group by v.k order by v.k",
      input,
    )
  }

  "distinct over joined values" should "match DuckDB" in {
    duckPaths(
      "select distinct v.w from t join (values (1, 10), (2, 10), (3, 20)) v(k, w) on t.id = v.k order by 1",
      input,
    )
  }

  "a joined values list with order by and limit" should "match DuckDB" in {
    duckPaths(
      "select t.id, v.w from t join (values (1, 10), (2, 20), (3, 30), (4, 40)) v(k, w) on t.id = v.k order by v.w desc limit 2",
      input,
    )
  }

  "duplicate keys in the values list" should "match DuckDB" in {
    duckPaths(
      "select t.id, v.w from t join (values (2, 20), (2, 20), (2, 30)) v(k, w) on t.id = v.k order by v.w",
      input,
    )
  }

  "a null join key in the values list" should "match DuckDB" in {
    duckPaths(
      "select t.id, v.w from t join (values (null, 10), (1, 10)) v(k, w) on t.id = v.k order by t.id",
      input,
    )
  }

  "text values joined to a table" should "match DuckDB" in {
    duckPaths(
      "select t.name, v.note from t join (values (1, 'one'), (2, 'two')) v(k, note) on t.id = v.k order by t.id",
      input,
    )
  }

  "joining values to an empty table" should "match DuckDB" in {
    // Pending: joining an empty table to a VALUES list fails in SqlValues.valuesOf with
    // "an integer is not supported". DuckDB returns no rows.
    pending
  }
