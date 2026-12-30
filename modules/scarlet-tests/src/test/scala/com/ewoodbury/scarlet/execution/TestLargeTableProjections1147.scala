package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1147: projections and column reordering over tables larger than 131,072 rows. Every
 * query is checked on all paths and against the DuckDB oracle with [[SqlQueryCheck.duckPaths]].
 * The fixture has 200,000 rows with NULLs in `v`, `s`, and `flag`, duplicate values in `v`, and a
 * small table `u` for joins. Shapes that Scarlet cannot answer are pinned as pending with DuckDB's
 * expected result noted in the Results on the assignment.
 */
final class TestLargeTableProjections1147 extends AnyFlatSpec with SqlQueryCheck:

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

  private val small: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("k", Array.tabulate(10)(i => i + 1)),
      WideInput.strings("label", Array.tabulate(10)(i => s"label-${i + 1}")),
    ),
    1,
  )

  private val input: Map[String, Dataset[Row]] = Map("t" -> big, "te" -> empty, "u" -> small)

  "a reordered projection" should "match DuckDB" in {
    duckPaths("select w, id, v from t order by id limit 20", input)
    duckPaths("select s, w, id from t order by id limit 20", input)
  }

  "a subset projection" should "match DuckDB" in {
    duckPaths("select v from t order by id limit 20", input)
    duckPaths("select id from t order by id limit 20", input)
  }

  "a repeated column" should "match DuckDB" in {
    duckPaths("select id, id, v from t order by id limit 20", input)
    duckPaths("select w, w, id from t order by id limit 20", input)
  }

  "a computed projection" should "match DuckDB" in {
    duckPaths("select v + 1, id, w * 2 from t order by id limit 20", input)
    duckPaths("select id - v, w + id from t order by id limit 20", input)
  }

  "reordering with a filter" should "match DuckDB" in {
    duckPaths("select w, id, v from t where v > 500 order by id limit 20", input)
    duckPaths("select id, w from t where v is null order by id limit 20", input)
  }

  "reordering with a boolean filter" should "match DuckDB" in {
    // Pending: `flag = true` is refused by name in SqlPred; assignment 800 owns that fix.
    pending
  }

  "reordering with LIMIT and OFFSET" should "match DuckDB" in {
    duckPaths("select w, id, v from t order by id limit 10 offset 5", input)
    duckPaths("select w, id from t order by id desc limit 10", input)
  }

  "a full-table reordered projection" should "match DuckDB" in {
    duckPaths("select w, id, v from t order by id", input)
  }

  "a join to a small table" should "match DuckDB" in {
    duckPaths(
      "select u.label, t.w, t.id from t join u on t.id = u.k order by t.id limit 20",
      input,
    )
    duckPaths(
      "select t.v, u.label, t.id from t join u on t.id = u.k where t.id > 5 order by t.id limit 20",
      input,
    )
  }

  "the same shapes on an empty table" should "match DuckDB" in {
    duckPaths("select w, id, v from te order by id limit 20", input)
    duckPaths("select id, id, v from te order by id limit 20", input)
    duckPaths(
      "select u.label, te.w, te.id from te join u on te.id = u.k order by te.id limit 20",
      input,
    )
  }

  "duplicates in the projection" should "be preserved" in {
    duckPaths("select v from t order by id limit 100", input)
    duckPaths("select s, id from t order by id limit 100", input)
  }
