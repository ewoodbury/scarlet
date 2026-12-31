package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}

/**
 * Assignment 1090: `SUM`, `COUNT`, `AVG`, `MIN` and `MAX` over `PARTITION BY` with no `ORDER BY`,
 * with `ORDER BY` and the default frame, and with explicit `RANGE` and `ROWS` frames, over ties in
 * the order key, NULL partitions, NULL values and single-row partitions. Every agreeing query runs
 * through [[SqlQueryCheck.duckPaths]]: optimize on and off, the row path, and the DuckDB oracle.
 * One shape is pinned as a refusal: a `GROUPS` frame does not parse. DuckDB expected rows for it
 * are recorded in the assignment's `## Results`.
 */
final class TestWindowAggregatesPartitions1090
    extends AnyFlatSpec
    with SqlBatch
    with SqlQueryCheck:

  private def input(name: String, kind: ColumnKind, cells: Vector[Cell]): WideInput =
    WideInput.ofCells(ColumnField(name, kind), cells)

  private val tables: Map[String, Dataset[Row]] = Map(
    "t" -> DatasetPlans.ofColumns(
      Vector(
        input(
          "k",
          ColumnKind.Int32,
          Vector(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11).map(Cell.Int32.apply),
        ),
        input(
          "g",
          ColumnKind.Int32,
          Vector(
            Cell.Int32(1),
            Cell.Int32(1),
            Cell.Int32(1),
            Cell.Int32(2),
            Cell.Int32(2),
            Cell.Int32(3),
            Cell.Null,
            Cell.Null,
            Cell.Int32(1),
            Cell.Int32(2),
            Cell.Int32(4),
          ),
        ),
        input(
          "ord",
          ColumnKind.Int32,
          Vector(1, 2, 2, 1, 3, 5, 2, 2, 3, 3, 1).map(Cell.Int32.apply),
        ),
        input(
          "v",
          ColumnKind.Int32,
          Vector(
            Cell.Int32(10),
            Cell.Int32(20),
            Cell.Null,
            Cell.Int32(40),
            Cell.Int32(50),
            Cell.Int32(60),
            Cell.Int32(70),
            Cell.Null,
            Cell.Int32(30),
            Cell.Int32(80),
            Cell.Int32(90),
          ),
        ),
      ),
      1,
    ),
    "empty" -> DatasetPlans.ofColumns(
      Vector(
        input("k", ColumnKind.Int32, Vector.empty),
        input("g", ColumnKind.Int32, Vector.empty),
        input("ord", ColumnKind.Int32, Vector.empty),
        input("v", ColumnKind.Int32, Vector.empty),
      ),
      1,
    ),
  )

  private def agree(sql: String): Unit =
    val (scarlet, _) = duckPaths(sql, tables)
    val _ = scarlet

  "SUM over a partition" should "total each partition, NULLs skipped" in {
    agree("select k, sum(v) over (partition by g) as s from t order by k")
  }

  "COUNT over a partition" should "count values and rows, NULLs skipped for count(v)" in {
    agree(
      "select k, count(v) over (partition by g) as c, count(*) over (partition by g) as ca from t order by k",
    )
  }

  "AVG over a partition" should "average the non-null values" in {
    agree("select k, avg(v) over (partition by g) as a from t order by k")
  }

  "MIN and MAX over a partition" should "fold each partition" in {
    agree(
      "select k, min(v) over (partition by g) as lo, max(v) over (partition by g) as hi from t order by k",
    )
  }

  "SUM over a partition ordered by ord" should "use the default frame, peers together" in {
    agree("select k, sum(v) over (partition by g order by ord) as s from t order by k, ord")
  }

  "COUNT over a partition ordered by ord" should "count the frame to the current row" in {
    agree("select k, count(*) over (partition by g order by ord) as c from t order by k, ord")
  }

  "AVG over a partition ordered by ord" should "average the frame to the current row" in {
    agree("select k, avg(v) over (partition by g order by ord) as a from t order by k, ord")
  }

  "SUM with an explicit RANGE frame" should "run from unbounded preceding to the current row" in {
    agree(
      "select k, sum(v) over (partition by g order by ord range between unbounded preceding and current row) as s from t order by k, ord",
    )
  }

  "SUM with a RANGE offset frame" should "run one step either side on the order key" in {
    agree(
      "select k, sum(v) over (partition by g order by ord range between 1 preceding and 1 following) as s from t order by k, ord",
    )
    agree(
      "select k, sum(v) over (partition by g order by ord range between 2 preceding and 1 preceding) as s from t order by k, ord",
    )
  }

  "SUM with a RANGE frame from the current row" should "run to unbounded following" in {
    agree(
      "select k, sum(v) over (partition by g order by ord range between current row and unbounded following) as s from t order by k, ord",
    )
  }

  "SUM with a ROWS frame" should "count rows, not peers" in {
    agree(
      "select k, sum(v) over (partition by g order by ord rows between 1 preceding and current row) as s from t order by k, ord",
    )
    agree(
      "select k, sum(v) over (partition by g order by ord rows between unbounded preceding and unbounded following) as s from t order by k, ord",
    )
    agree(
      "select k, sum(v) over (partition by g order by ord rows between current row and current row) as s from t order by k, ord",
    )
    agree(
      "select k, sum(v) over (partition by g order by ord rows between 1 following and 1 following) as s from t order by k, ord",
    )
  }

  "SUM with no partition" should "total the whole input" in {
    agree("select k, sum(v) over () as s from t order by k")
    agree("select k, count(*) over () as c from t order by k")
    agree("select k, sum(v) over (order by ord) as s from t order by k, ord")
  }

  "SUM over two partition keys" should "partition by both" in {
    agree("select k, sum(v) over (partition by g, ord) as s from t order by k")
  }

  "windowed aggregates over an empty input" should "return no rows" in {
    agree("select k, sum(v) over (partition by g) as s from empty order by k")
    agree("select k, sum(v) over (partition by g order by ord) as s from empty order by k")
    agree(
      "select k, sum(v) over (partition by g order by ord range between 1 preceding and 1 following) as s from empty order by k",
    )
  }

  "windowed aggregates with a filter" should "window the surviving rows" in {
    agree(
      "select k, sum(v) over (partition by g order by ord) as s from t where g = 1 order by k, ord",
    )
  }

  "a GROUPS frame" should "be refused by name" in {
    // DuckDB returns (1,30), (2,60), (3,60), (4,170), (5,170), (6,60), (7,70), (8,70),
    // (9,50), (10,170), (11,90) for the query below.
    refused(
      "select k, sum(v) over (partition by g order by ord groups between 1 preceding and 1 following) as s from t order by k, ord",
      "groups",
      tables,
    )
  }
