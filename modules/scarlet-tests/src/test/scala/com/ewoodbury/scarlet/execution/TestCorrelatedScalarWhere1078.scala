package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1078: correlated scalar subqueries containing aggregates in `WHERE` — `AVG`, `MAX`,
 * `MIN`, `SUM` and `COUNT` over the inner rows sharing the outer key, with keys that match no
 * inner row (the aggregate is `NULL`, or `0` for counts), `NULL` outer keys, an empty inner table,
 * `NULL` inner values, and a correlated subquery combined with a join. Non-aggregate correlated
 * scalars were pinned in `TestSqlCorrelate` and aggregate ones in the select list in 981; this
 * suite takes the `WHERE` forms. Every query runs through [[SqlQueryCheck.agreePaths]]: optimize
 * on and off, the row path, and the DuckDB oracle, with pinned expected rows.
 */
final class TestCorrelatedScalarWhere1078 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val outer: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array(1, 2, 3, 4, 5, 6, 7, 8)),
      WideInput.nullableInts(
        "k",
        Array(1, 1, 2, 2, 3, 0, 4, 1),
        Array(true, true, true, true, true, false, true, true),
      ),
      WideInput.ints("v", Array(10, 20, 5, 15, 100, 7, 50, 30)),
    ),
    2,
  )

  private val details: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.nullableInts(
        "k",
        Array(1, 1, 1, 2, 2, 3),
        Array(true, true, true, true, true, true),
      ),
      WideInput.ints("x", Array(10, 20, 30, 4, 8, 100)),
    ),
    2,
  )

  private val emptyDetails: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.nullableInts("k", Array.empty, Array.empty),
      WideInput.ints("x", Array.empty),
    ),
    1,
  )

  private val nullableDetails: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.nullableInts("k", Array(1, 1, 2), Array(true, true, true)),
      WideInput.nullableInts("x", Array(10, 0, 5), Array(true, false, true)),
    ),
    2,
  )

  private val labels: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("k", Array(1, 2, 3, 4)),
      WideInput.strings("label", Array("one", "two", "three", "four")),
    ),
    2,
  )

  private val tables: Map[String, Dataset[Row]] =
    Map("o" -> outer, "d" -> details, "e" -> emptyDetails, "n" -> nullableDetails, "r" -> labels)

  private def id(value: Int): Vector[Cell] = Vector(Cell.Int32(value))

  "above the group average" should "keep only the rows over their key's average" in {
    agreePaths(
      "select id from o where v > (select avg(x) from d where d.k = o.k) order by id",
      List(id(4), id(8)),
      tables,
    )
  }

  "at or above the group maximum" should "keep the rows at the group maximum" in {
    agreePaths(
      "select id from o where v >= (select max(x) from d where d.k = o.k) order by id",
      List(id(4), id(5), id(8)),
      tables,
    )
  }

  "below the group minimum" should "keep no rows" in {
    agreePaths(
      "select id from o where v < (select min(x) from d where d.k = o.k) order by id",
      List.empty[Vector[Cell]],
      tables,
    )
  }

  "above the group sum" should "keep only rows over the summed group" in {
    agreePaths(
      "select id from o where v > (select sum(x) from d where d.k = o.k) order by id",
      List(id(4)),
      tables,
    )
  }

  "with more than one inner row" should "keep the rows whose key matches two or more" in {
    agreePaths(
      "select id from o where (select count(*) from d where d.k = o.k) > 1 order by id",
      List(id(1), id(2), id(3), id(4), id(8)),
      tables,
    )
  }

  "with no inner rows" should "keep the unmatched key and the null key" in {
    agreePaths(
      "select id from o where (select count(*) from d where d.k = o.k) = 0 order by id",
      List(id(6), id(7)),
      tables,
    )
  }

  "differing from the group average" should "keep rows unequal to the average, nulls unknown" in {
    agreePaths(
      "select id from o where v <> (select avg(x) from d where d.k = o.k) order by id",
      List(id(1), id(3), id(4), id(8)),
      tables,
    )
  }

  "at or above the group average" should "keep rows at the average and above" in {
    agreePaths(
      "select id from o where v >= (select avg(x) from d where d.k = o.k) order by id",
      List(id(2), id(4), id(5), id(8)),
      tables,
    )
  }

  "equal to the group maximum" should "keep rows equal to the maximum" in {
    agreePaths(
      "select id from o where v = (select max(x) from d where d.k = o.k) order by id",
      List(id(5), id(8)),
      tables,
    )
  }

  "not above the group average" should "keep rows below the average, nulls unknown" in {
    agreePaths(
      "select id from o where not (v > (select avg(x) from d where d.k = o.k)) order by id",
      List(id(1), id(2), id(3), id(5)),
      tables,
    )
  }

  "with a null aggregate" should "keep the unmatched and null-key rows" in {
    agreePaths(
      "select id from o where (select avg(x) from d where d.k = o.k) is null order by id",
      List(id(6), id(7)),
      tables,
    )
  }

  "combined with a join" should "keep the joined rows above their key's average" in {
    agreePaths(
      "select o.id, r.label from o join r on r.k = o.k " +
        "where o.v > (select avg(x) from d where d.k = o.k) order by o.id",
      List(
        Vector(Cell.Int32(4), Cell.Utf8("two")),
        Vector(Cell.Int32(8), Cell.Utf8("one")),
      ),
      tables,
    )
  }

  "over an empty inner table" should "keep no rows above a null average" in {
    agreePaths(
      "select id from o where v > (select avg(x) from e where e.k = o.k) order by id",
      List.empty[Vector[Cell]],
      tables,
    )
  }

  "over an empty inner table" should "count zero inner rows for every outer row" in {
    agreePaths(
      "select id from o where (select count(*) from e where e.k = o.k) = 0 order by id",
      List(id(1), id(2), id(3), id(4), id(5), id(6), id(7), id(8)),
      tables,
    )
  }

  "with null inner values" should "average over the non-null values only" in {
    agreePaths(
      "select id from o where v > (select avg(x) from n where n.k = o.k) order by id",
      List(id(2), id(4), id(8)),
      tables,
    )
  }
