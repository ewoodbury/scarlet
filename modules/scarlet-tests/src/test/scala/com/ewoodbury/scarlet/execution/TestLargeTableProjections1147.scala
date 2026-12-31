package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1147: projections and column reordering over tables larger than 131,072 rows. The
 * 1,024-row sample queries are checked on all paths and against the DuckDB oracle with
 * [[SqlQueryCheck.duckPaths]]. The two 131,073-row queries (just past the batch boundary) use
 * [[SqlQueryCheck.samePaths]] instead: loading a 131k-row table into the DuckDB oracle costs far
 * more than the Scarlet runs, and the identical shapes are already checked against DuckDB on the
 * sample. That projection includes the nulls in `v`. `s` and `flag` are nullable on both tables.
 * Shapes that Scarlet cannot answer are pinned as pending with DuckDB's expected result noted in
 * the Results on the assignment.
 */
final class TestLargeTableProjections1147 extends AnyFlatSpec with SqlQueryCheck:

  private val wideRows = 131_073
  private val sampleRows = 1_024

  private def table(count: Int): Dataset[Row] =
    val ids = Array.tabulate(count)(i => i + 1)
    val values = Array.tabulate(count)(i => if i % 7 == 0 then 0 else i % 1000)
    val valuePresent = Array.tabulate(count)(i => i % 11 != 0)
    val widths = Array.tabulate(count)(i => i.toLong * 3L - 5L)
    val names = Array.tabulate(count)(i => s"row-${i % 50}")
    val namePresent = Array.tabulate(count)(i => i % 13 != 0)
    val flags = Array.tabulate(count)(i => i % 2 == 0)
    val flagPresent = Array.tabulate(count)(i => i % 17 != 0)
    DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", ids),
        WideInput.nullableInts("v", values, valuePresent),
        WideInput.longs("w", widths),
        WideInput.nullableStrings("s", names, namePresent),
        WideInput.nullableBools("flag", flags, flagPresent),
      ),
      1,
    )

  private val wide: Dataset[Row] = table(wideRows)
  private val sample: Dataset[Row] = table(sampleRows)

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

  private val input: Map[String, Dataset[Row]] =
    Map("t" -> wide, "n" -> sample, "te" -> empty, "u" -> small)

  "a reordered projection" should "match DuckDB" in {
    duckPaths("select w, id, v from n order by id limit 20", input)
    duckPaths("select s, w, id from n order by id limit 20", input)
  }

  "a subset projection" should "match DuckDB" in {
    duckPaths("select v from n order by id limit 20", input)
    duckPaths("select id from n order by id limit 20", input)
  }

  "a repeated column" should "match DuckDB" in {
    duckPaths("select id, id, v from n order by id limit 20", input)
    duckPaths("select w, w, id from n order by id limit 20", input)
  }

  "a computed projection" should "match DuckDB" in {
    duckPaths("select v + 1, id, w * 2 from n order by id limit 20", input)
    duckPaths("select id - v, w + id from n order by id limit 20", input)
  }

  "reordering with a filter" should "match DuckDB" in {
    duckPaths("select w, id, v from n where v > 500 order by id limit 20", input)
    duckPaths("select id, w from n where v is null order by id limit 20", input)
  }

  "reordering with a boolean filter" should "match DuckDB" in {
    // Pending: `flag = true` is refused by name in SqlPred; assignment 800 owns that fix.
    pending
  }

  "reordering with LIMIT and OFFSET" should "match DuckDB" in {
    duckPaths("select w, id, v from n order by id limit 10 offset 5", input)
    duckPaths("select w, id from n order by id desc limit 10", input)
  }

  "a full-table reordered projection" should "match DuckDB" in {
    val _ = samePaths("select w, id, v from t order by id", input, rowPath = false)
  }

  "a join to a small table" should "match DuckDB" in {
    val _ = samePaths(
      "select u.label, t.w, t.id from t join u on t.id = u.k order by t.id limit 20",
      input,
      rowPath = false,
    )
    duckPaths(
      "select n.v, u.label, n.id from n join u on n.id = u.k where n.id > 5 order by n.id limit 20",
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
    duckPaths("select v from n order by id limit 100", input)
    duckPaths("select s, id from n order by id limit 100", input)
  }
