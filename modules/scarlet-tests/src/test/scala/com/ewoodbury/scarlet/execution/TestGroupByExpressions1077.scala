package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, Row}

/**
 * Assignment 1077: GROUP BY on computed expressions. Grouping by a plain column or an addition
 * agrees with DuckDB, including the null group and after a join. Grouping by `%`, by a CASE
 * expression, by an alias, or by position is refused in lead-owned `SqlGroup`; DuckDB's expected
 * rows are recorded in the assignment Results.
 */
final class TestGroupByExpressions1077 extends AnyFlatSpec with SqlQueryCheck:

  private val t: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput
        .nullableStrings("g", Array("x", "x", "y", "y", ""), Array(true, true, true, true, false)),
      WideInput.nullableInts("v", Array(10, 20, 30, 0, 50), Array(true, true, true, false, true)),
      WideInput.ints("w", Array(1, 2, 3, 4, 5)),
    ),
    1,
  )

  private val r: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(WideInput.ints("w", Array(1, 3, 5)), WideInput.strings("tag", Array("a", "b", "c"))),
    1,
  )

  private val input: Map[String, Dataset[Row]] = Map("t" -> t, "r" -> r)

  "GROUP BY" should "agree with DuckDB on a column and an addition" in {
    agreePaths(
      "select g, count(*) from t group by g order by 1",
      List(
        Vector(Cell.Utf8("x"), Cell.Int64(2)),
        Vector(Cell.Utf8("y"), Cell.Int64(2)),
        Vector(Cell.Null, Cell.Int64(1)),
      ),
      input,
    )
    agreePaths(
      "select v + w, count(*) from t group by v + w order by 1",
      List(
        Vector(Cell.Int32(11), Cell.Int64(1)),
        Vector(Cell.Int32(22), Cell.Int64(1)),
        Vector(Cell.Int32(33), Cell.Int64(1)),
        Vector(Cell.Int32(55), Cell.Int64(1)),
        Vector(Cell.Null, Cell.Int64(1)),
      ),
      input,
    )
    agreePaths(
      "select t.g, count(*) from t join r on t.w = r.w group by t.g order by 1",
      List(
        Vector(Cell.Utf8("x"), Cell.Int64(1)),
        Vector(Cell.Utf8("y"), Cell.Int64(1)),
        Vector(Cell.Null, Cell.Int64(1)),
      ),
      input,
    )
  }

  it should "refuse grouping by modulo, alias, or position" in {
    refused(
      "select v % 10, count(*) from t group by v % 10 order by 1",
      "that SQL syntax is not supported",
      input,
    )
    refused(
      "select v % 10 as m, count(*) from t group by m order by m",
      "that SQL syntax is not supported",
      input,
    )
    refused(
      "select v % 10, count(*) from t group by 1 order by 1",
      "that SQL syntax is not supported",
      input,
    )
    refused(
      "select v % 10, count(*) from t group by v % 10 having count(*) > 1 order by 1",
      "that SQL syntax is not supported",
      input,
    )
    refused(
      "select v % 10, sum(w) from t group by v % 10 having sum(w) > 5 order by 1",
      "that SQL syntax is not supported",
      input,
    )
    refused(
      "select v % 10, count(*) from t group by v % 10 having v % 10 > 0 order by 1",
      "that SQL syntax is not supported",
      input,
    )
    refused(
      "select v % 10, count(*) from t group by v % 10 order by count(*) desc",
      "that SQL syntax is not supported",
      input,
    )
    refused(
      "select t.v % 10, count(*) from t join r on t.w = r.w group by t.v % 10 order by 1",
      "that SQL syntax is not supported",
      input,
    )
    refused(
      "select count(*) from t group by v % 10 order by 1",
      "that SQL syntax is not supported",
      input,
    )
    refused(
      "select g, v % 10, count(*) from t group by g, v % 10 order by 1, 2",
      "that SQL syntax is not supported",
      input,
    )
    refused(
      "select v % 10, count(*) from t where v > 15 group by v % 10 order by 1",
      "that SQL syntax is not supported",
      input,
    )
  }

  it should "refuse grouping by a CASE expression" in {
    refused(
      "select case when v > 15 then 'big' else 'small' end, count(*) from t group by case when v > 15 then 'big' else 'small' end order by 1",
      "a grouped select lists the keys",
      input,
    )
  }
