package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * SELECT-list scalar subqueries containing aggregates: uncorrelated totals beside each row,
 * correlated aggregates, aggregates over empty or all-NULL input, arithmetic between a column and
 * a scalar subquery, a scalar subquery in a grouped query, and a subquery returning more than one
 * row. Every query runs through [[SqlQueryCheck.agreePaths]]: optimize on and off, the row path,
 * and the DuckDB oracle, with pinned expected rows.
 */
class TestSelectScalarSubqueryAggregates981 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  "an uncorrelated count" should "repeat the total beside each row" in {
    agreePaths(
      "select k, (select count(*) from t) as n from t order by k asc nulls last, v asc nulls last",
      List(
        Vector(Cell.Int32(1), Cell.Int64(9L)),
        Vector(Cell.Int32(1), Cell.Int64(9L)),
        Vector(Cell.Int32(1), Cell.Int64(9L)),
        Vector(Cell.Int32(1), Cell.Int64(9L)),
        Vector(Cell.Int32(2), Cell.Int64(9L)),
        Vector(Cell.Int32(2), Cell.Int64(9L)),
        Vector(Cell.Int32(2), Cell.Int64(9L)),
        Vector(Cell.Int32(3), Cell.Int64(9L)),
        Vector(Cell.Null, Cell.Int64(9L)),
      ),
      tables,
    )
  }

  "an uncorrelated sum" should "repeat the total beside each row" in {
    agreePaths(
      "select k, (select sum(v) from t) as s from t order by k asc nulls last, v asc nulls last",
      List(
        Vector(Cell.Int32(1), Cell.Int64(65L)),
        Vector(Cell.Int32(1), Cell.Int64(65L)),
        Vector(Cell.Int32(1), Cell.Int64(65L)),
        Vector(Cell.Int32(1), Cell.Int64(65L)),
        Vector(Cell.Int32(2), Cell.Int64(65L)),
        Vector(Cell.Int32(2), Cell.Int64(65L)),
        Vector(Cell.Int32(2), Cell.Int64(65L)),
        Vector(Cell.Int32(3), Cell.Int64(65L)),
        Vector(Cell.Null, Cell.Int64(65L)),
      ),
      tables,
    )
  }

  "an uncorrelated average" should "repeat the average beside each row" in {
    agreePaths(
      "select k, (select avg(v) from t) as a from t order by k asc nulls last, v asc nulls last",
      List(
        Vector(Cell.Int32(1), Cell.Float64(65.0 / 7.0)),
        Vector(Cell.Int32(1), Cell.Float64(65.0 / 7.0)),
        Vector(Cell.Int32(1), Cell.Float64(65.0 / 7.0)),
        Vector(Cell.Int32(1), Cell.Float64(65.0 / 7.0)),
        Vector(Cell.Int32(2), Cell.Float64(65.0 / 7.0)),
        Vector(Cell.Int32(2), Cell.Float64(65.0 / 7.0)),
        Vector(Cell.Int32(2), Cell.Float64(65.0 / 7.0)),
        Vector(Cell.Int32(3), Cell.Float64(65.0 / 7.0)),
        Vector(Cell.Null, Cell.Float64(65.0 / 7.0)),
      ),
      tables,
    )
  }

  "an uncorrelated min and max" should "repeat the bounds beside each row" in {
    agreePaths(
      "select k, (select min(v) from t) as lo, (select max(v) from t) as hi from t order by k asc nulls last, v asc nulls last",
      List(
        Vector(Cell.Int32(1), Cell.Int64(3L), Cell.Int64(20L)),
        Vector(Cell.Int32(1), Cell.Int64(3L), Cell.Int64(20L)),
        Vector(Cell.Int32(1), Cell.Int64(3L), Cell.Int64(20L)),
        Vector(Cell.Int32(1), Cell.Int64(3L), Cell.Int64(20L)),
        Vector(Cell.Int32(2), Cell.Int64(3L), Cell.Int64(20L)),
        Vector(Cell.Int32(2), Cell.Int64(3L), Cell.Int64(20L)),
        Vector(Cell.Int32(2), Cell.Int64(3L), Cell.Int64(20L)),
        Vector(Cell.Int32(3), Cell.Int64(3L), Cell.Int64(20L)),
        Vector(Cell.Null, Cell.Int64(3L), Cell.Int64(20L)),
      ),
      tables,
    )
  }

  "an uncorrelated aggregate with a where clause" should "total only the matching rows" in {
    agreePaths(
      "select k, (select min(v) from t where v > 8) as hi from t order by k asc nulls last, v asc nulls last",
      List(
        Vector(Cell.Int32(1), Cell.Int64(10L)),
        Vector(Cell.Int32(1), Cell.Int64(10L)),
        Vector(Cell.Int32(1), Cell.Int64(10L)),
        Vector(Cell.Int32(1), Cell.Int64(10L)),
        Vector(Cell.Int32(2), Cell.Int64(10L)),
        Vector(Cell.Int32(2), Cell.Int64(10L)),
        Vector(Cell.Int32(2), Cell.Int64(10L)),
        Vector(Cell.Int32(3), Cell.Int64(10L)),
        Vector(Cell.Null, Cell.Int64(10L)),
      ),
      tables,
    )
  }

  "arithmetic with a scalar subquery" should "add the total to each value" in {
    agreePaths(
      "select k, v + (select sum(v) from t) as adj from t order by k asc nulls last, v asc nulls last",
      List(
        Vector(Cell.Int32(1), Cell.Int64(75L)),
        Vector(Cell.Int32(1), Cell.Int64(75L)),
        Vector(Cell.Int32(1), Cell.Int64(75L)),
        Vector(Cell.Int32(1), Cell.Int64(85L)),
        Vector(Cell.Int32(2), Cell.Int64(70L)),
        Vector(Cell.Int32(2), Cell.Int64(72L)),
        Vector(Cell.Int32(2), Cell.Null),
        Vector(Cell.Int32(3), Cell.Null),
        Vector(Cell.Null, Cell.Int64(68L)),
      ),
      tables,
    )
  }

  "a scalar subquery in a grouped query" should "refuse, since grouped selects list only keys and aggregates" in {
    refused(
      "select k, count(*) as n, (select max(v) from t) as top from t group by k order by k asc nulls last",
      "a grouped select lists the keys",
      tables,
    )
  }

  "aggregates over an empty input" should "count zero and total null" in {
    agreePaths(
      "select k, (select count(*) from empty) as n, (select sum(v) from empty) as s, (select avg(v) from empty) as a from t order by k asc nulls last, v asc nulls last",
      List(
        Vector(Cell.Int32(1), Cell.Int64(0L), Cell.Null, Cell.Null),
        Vector(Cell.Int32(1), Cell.Int64(0L), Cell.Null, Cell.Null),
        Vector(Cell.Int32(1), Cell.Int64(0L), Cell.Null, Cell.Null),
        Vector(Cell.Int32(1), Cell.Int64(0L), Cell.Null, Cell.Null),
        Vector(Cell.Int32(2), Cell.Int64(0L), Cell.Null, Cell.Null),
        Vector(Cell.Int32(2), Cell.Int64(0L), Cell.Null, Cell.Null),
        Vector(Cell.Int32(2), Cell.Int64(0L), Cell.Null, Cell.Null),
        Vector(Cell.Int32(3), Cell.Int64(0L), Cell.Null, Cell.Null),
        Vector(Cell.Null, Cell.Int64(0L), Cell.Null, Cell.Null),
      ),
      tables,
    )
  }

  "aggregates over all-null input" should "count zero and total null" in {
    agreePaths(
      "select k, (select count(v) from nulls) as n, (select sum(v) from nulls) as s, (select avg(v) from nulls) as a from t order by k asc nulls last, v asc nulls last",
      List(
        Vector(Cell.Int32(1), Cell.Int64(0L), Cell.Null, Cell.Null),
        Vector(Cell.Int32(1), Cell.Int64(0L), Cell.Null, Cell.Null),
        Vector(Cell.Int32(1), Cell.Int64(0L), Cell.Null, Cell.Null),
        Vector(Cell.Int32(1), Cell.Int64(0L), Cell.Null, Cell.Null),
        Vector(Cell.Int32(2), Cell.Int64(0L), Cell.Null, Cell.Null),
        Vector(Cell.Int32(2), Cell.Int64(0L), Cell.Null, Cell.Null),
        Vector(Cell.Int32(2), Cell.Int64(0L), Cell.Null, Cell.Null),
        Vector(Cell.Int32(3), Cell.Int64(0L), Cell.Null, Cell.Null),
        Vector(Cell.Null, Cell.Int64(0L), Cell.Null, Cell.Null),
      ),
      tables,
    )
  }

  "a correlated count" should "count the matching rows per key" in {
    agreePaths(
      "select k, (select count(*) from t u where u.k = t.k) as n from t order by k asc nulls last, v asc nulls last",
      List(
        Vector(Cell.Int32(1), Cell.Int64(4L)),
        Vector(Cell.Int32(1), Cell.Int64(4L)),
        Vector(Cell.Int32(1), Cell.Int64(4L)),
        Vector(Cell.Int32(1), Cell.Int64(4L)),
        Vector(Cell.Int32(2), Cell.Int64(3L)),
        Vector(Cell.Int32(2), Cell.Int64(3L)),
        Vector(Cell.Int32(2), Cell.Int64(3L)),
        Vector(Cell.Int32(3), Cell.Int64(1L)),
        Vector(Cell.Null, Cell.Int64(0L)),
      ),
      tables,
    )
  }

  "a correlated sum" should "total the matching rows per key" in {
    agreePaths(
      "select k, (select sum(v) from t u where u.k = t.k) as s from t order by k asc nulls last, v asc nulls last",
      List(
        Vector(Cell.Int32(1), Cell.Int64(50L)),
        Vector(Cell.Int32(1), Cell.Int64(50L)),
        Vector(Cell.Int32(1), Cell.Int64(50L)),
        Vector(Cell.Int32(1), Cell.Int64(50L)),
        Vector(Cell.Int32(2), Cell.Int64(12L)),
        Vector(Cell.Int32(2), Cell.Int64(12L)),
        Vector(Cell.Int32(2), Cell.Int64(12L)),
        Vector(Cell.Int32(3), Cell.Null),
        Vector(Cell.Null, Cell.Null),
      ),
      tables,
    )
  }

  "a correlated count with a where clause" should "count only the matching rows per key" in {
    agreePaths(
      "select k, (select count(*) from t u where u.k = t.k and u.v > 10) as big from t order by k asc nulls last, v asc nulls last",
      List(
        Vector(Cell.Int32(1), Cell.Int64(1L)),
        Vector(Cell.Int32(1), Cell.Int64(1L)),
        Vector(Cell.Int32(1), Cell.Int64(1L)),
        Vector(Cell.Int32(1), Cell.Int64(1L)),
        Vector(Cell.Int32(2), Cell.Int64(0L)),
        Vector(Cell.Int32(2), Cell.Int64(0L)),
        Vector(Cell.Int32(2), Cell.Int64(0L)),
        Vector(Cell.Int32(3), Cell.Int64(0L)),
        Vector(Cell.Null, Cell.Int64(0L)),
      ),
      tables,
    )
  }

  "a correlated average" should "average the matching rows per key" in {
    agreePaths(
      "select k, (select avg(v) from t u where u.k = t.k) as a from t order by k asc nulls last, v asc nulls last",
      List(
        Vector(Cell.Int32(1), Cell.Float64(12.5)),
        Vector(Cell.Int32(1), Cell.Float64(12.5)),
        Vector(Cell.Int32(1), Cell.Float64(12.5)),
        Vector(Cell.Int32(1), Cell.Float64(12.5)),
        Vector(Cell.Int32(2), Cell.Float64(6.0)),
        Vector(Cell.Int32(2), Cell.Float64(6.0)),
        Vector(Cell.Int32(2), Cell.Float64(6.0)),
        Vector(Cell.Int32(3), Cell.Null),
        Vector(Cell.Null, Cell.Null),
      ),
      tables,
    )
  }

  "a correlated min" should "bound the matching rows per key" in {
    agreePaths(
      "select k, (select min(v) from t u where u.k = t.k) as lo from t order by k asc nulls last, v asc nulls last",
      List(
        Vector(Cell.Int32(1), Cell.Int32(10)),
        Vector(Cell.Int32(1), Cell.Int32(10)),
        Vector(Cell.Int32(1), Cell.Int32(10)),
        Vector(Cell.Int32(1), Cell.Int32(10)),
        Vector(Cell.Int32(2), Cell.Int32(5)),
        Vector(Cell.Int32(2), Cell.Int32(5)),
        Vector(Cell.Int32(2), Cell.Int32(5)),
        Vector(Cell.Int32(3), Cell.Null),
        Vector(Cell.Null, Cell.Null),
      ),
      tables,
    )
  }

  "a correlated max" should "bound the matching rows per key" in {
    agreePaths(
      "select k, (select max(v) from t u where u.k = t.k) as hi from t order by k asc nulls last, v asc nulls last",
      List(
        Vector(Cell.Int32(1), Cell.Int32(20)),
        Vector(Cell.Int32(1), Cell.Int32(20)),
        Vector(Cell.Int32(1), Cell.Int32(20)),
        Vector(Cell.Int32(1), Cell.Int32(20)),
        Vector(Cell.Int32(2), Cell.Int32(7)),
        Vector(Cell.Int32(2), Cell.Int32(7)),
        Vector(Cell.Int32(2), Cell.Int32(7)),
        Vector(Cell.Int32(3), Cell.Null),
        Vector(Cell.Null, Cell.Null),
      ),
      tables,
    )
  }

  "two correlated subqueries in one select" should "match DuckDB" in {
    agreePaths(
      "select k, (select min(v) from t u where u.k = t.k) as lo, (select max(v) from t u where u.k = t.k) as hi from t order by k asc nulls last, v asc nulls last",
      List(
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(20)),
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(20)),
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(20)),
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(20)),
        Vector(Cell.Int32(2), Cell.Int32(5), Cell.Int32(7)),
        Vector(Cell.Int32(2), Cell.Int32(5), Cell.Int32(7)),
        Vector(Cell.Int32(2), Cell.Int32(5), Cell.Int32(7)),
        Vector(Cell.Int32(3), Cell.Null, Cell.Null),
        Vector(Cell.Null, Cell.Null, Cell.Null),
      ),
      tables,
    )
  }

  "a scalar subquery returning more than one row" should "refuse" in {
    refused(
      "select k, (select v from vals) as v2 from t",
      "more than one row",
      tables,
    )
  }

  private def tables: Map[String, Dataset[Row]] =
    Map(
      "t" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.nullableInts(
            "k",
            Array(1, 1, 1, 1, 2, 2, 2, 3, 0),
            Array(true, true, true, true, true, true, true, true, false),
          ),
          WideInput.nullableInts(
            "v",
            Array(10, 20, 10, 10, 5, 0, 7, 0, 3),
            Array(true, true, true, true, true, false, true, false, true),
          ),
        ),
        1,
      ),
      "empty" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", Array.empty[Int]),
          WideInput.ints("v", Array.empty[Int]),
        ),
        1,
      ),
      "nulls" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2)),
          WideInput.nullableInts("v", Array(0, 0), Array(false, false)),
        ),
        1,
      ),
      "vals" -> DatasetPlans.ofColumns(
        Vector(WideInput.ints("v", Array(10, 20, 10, 10, 5, 7, 3))),
        1,
      ),
    )
