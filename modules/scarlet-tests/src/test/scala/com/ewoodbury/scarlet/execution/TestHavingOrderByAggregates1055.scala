package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, Row}

/**
 * Assignment 1055: HAVING and ORDER BY on aggregates that do not appear in the select list.
 * `count`, `sum`, `min`, and `max` in HAVING and in ORDER BY when the aggregate is also selected
 * agree with DuckDB, including after a join and on an empty input. Shapes that need lead-owned
 * `SqlGroup` work — `avg` or expression or `count(distinct)` in HAVING, ORDER BY on an aggregate
 * that is not selected, and ORDER BY on an aggregate together with HAVING — are pinned as
 * refusals, with DuckDB's expected rows recorded in the assignment Results.
 */
final class TestHavingOrderByAggregates1055 extends AnyFlatSpec with SqlQueryCheck:

  private val sales: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.nullableStrings(
        "g",
        Array("x", "x", "y", "y", "z", "x", "y"),
        Array(true, true, true, true, true, true, false),
      ),
      WideInput.nullableInts(
        "v",
        Array(10, 20, 30, 0, 5, 7, 40),
        Array(true, true, true, false, true, true, true),
      ),
      WideInput.ints("w", Array(1, 2, 3, 4, 5, 6, 7)),
    ),
    1,
  )

  private val tags: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("w", Array(1, 2, 3, 4, 5, 6, 7)),
      WideInput.strings("label", Array("a", "b", "c", "d", "e", "f", "g")),
    ),
    1,
  )

  private val emptySales: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.nullableStrings("g", Array.empty[String], Array.empty[Boolean]),
      WideInput.nullableInts("v", Array.empty[Int], Array.empty[Boolean]),
      WideInput.ints("w", Array.empty[Int]),
    ),
    1,
  )

  private val input: Map[String, Dataset[Row]] =
    Map("sales" -> sales, "tags" -> tags, "empty" -> emptySales)

  private def keys(values: String*): List[Vector[Cell]] =
    values.map(v => Vector(Cell.Utf8(v))).toList

  "HAVING" should "filter on count, sum, min, and max not in the select list" in {
    agreePaths(
      "select g from sales group by g having count(*) > 1 order by g",
      keys("x", "y"),
      input,
    )
    agreePaths(
      "select g from sales group by g having count(v) > 1 order by g",
      keys("x"),
      input,
    )
    agreePaths(
      "select g from sales group by g having sum(v) > 20 order by g",
      List(Vector(Cell.Utf8("x")), Vector(Cell.Utf8("y")), Vector(Cell.Null)),
      input,
    )
    agreePaths(
      "select g from sales group by g having min(v) > 5 order by g",
      List(Vector(Cell.Utf8("x")), Vector(Cell.Utf8("y")), Vector(Cell.Null)),
      input,
    )
    agreePaths(
      "select g from sales group by g having max(v) < 35 order by g",
      keys("x", "y", "z"),
      input,
    )
    agreePaths(
      "select g from sales group by g having count(*) > 1 and sum(v) > 25 order by g",
      keys("x", "y"),
      input,
    )
    agreePaths(
      "select g from sales group by g having sum(v) is null order by g",
      List.empty,
      input,
    )
    agreePaths(
      "select g, count(*) from sales group by g having sum(v) > 20 order by g",
      List(
        Vector(Cell.Utf8("x"), Cell.Int64(3)),
        Vector(Cell.Utf8("y"), Cell.Int64(2)),
        Vector(Cell.Null, Cell.Int64(1)),
      ),
      input,
    )
    agreePaths(
      "select g from sales group by g having count(*) > 1 order by g limit 2",
      keys("x", "y"),
      input,
    )
  }

  it should "agree on an empty input" in {
    agreePaths(
      "select g from empty group by g having count(*) > 0 order by g",
      List.empty,
      input,
    )
  }

  it should "agree after a join" in {
    agreePaths(
      "select sales.g from sales join tags on sales.w = tags.w group by sales.g having count(*) > 1 order by sales.g",
      keys("x", "y"),
      input,
    )
    agreePaths(
      "select sales.g from sales join tags on sales.w = tags.w group by sales.g having sum(sales.v) > 20 order by sales.g",
      List(Vector(Cell.Utf8("x")), Vector(Cell.Utf8("y")), Vector(Cell.Null)),
      input,
    )
    agreePaths(
      "select sales.g, count(*) from sales join tags on sales.w = tags.w group by sales.g having sum(sales.v) > 20 order by sales.g",
      List(
        Vector(Cell.Utf8("x"), Cell.Int64(3)),
        Vector(Cell.Utf8("y"), Cell.Int64(2)),
        Vector(Cell.Null, Cell.Int64(1)),
      ),
      input,
    )
    agreePaths(
      "select label from tags group by label having count(*) > 0 order by label",
      keys("a", "b", "c", "d", "e", "f", "g"),
      input,
    )
  }

  "ORDER BY" should "order by an aggregate that is also selected" in {
    agreePaths(
      "select g, sum(v) from sales group by g order by sum(v) desc, g",
      List(
        Vector(Cell.Null, Cell.Int64(40)),
        Vector(Cell.Utf8("x"), Cell.Int64(37)),
        Vector(Cell.Utf8("y"), Cell.Int64(30)),
        Vector(Cell.Utf8("z"), Cell.Int64(5)),
      ),
      input,
    )
    agreePaths(
      "select g, count(*) from sales group by g order by count(*) desc, g",
      List(
        Vector(Cell.Utf8("x"), Cell.Int64(3)),
        Vector(Cell.Utf8("y"), Cell.Int64(2)),
        Vector(Cell.Utf8("z"), Cell.Int64(1)),
        Vector(Cell.Null, Cell.Int64(1)),
      ),
      input,
    )
  }

  it should "refuse ORDER BY on an aggregate that is not selected" in {
    refused(
      "select g from sales group by g order by sum(v) desc, g",
      "a grouped select lists the keys, then count, sum, min, max, and count(distinct)",
      input,
    )
    refused(
      "select g from sales group by g order by count(*) desc, g",
      "a grouped select lists the keys, then count, sum, min, max, and count(distinct)",
      input,
    )
    refused(
      "select g from sales group by g order by avg(v) desc, g",
      "a grouped select lists the keys, then count, sum, min, max, and count(distinct)",
      input,
    )
    refused(
      "select g from sales group by g having count(*) >= 2 order by sum(v) desc, g",
      "ORDER BY is not supported",
      input,
    )
  }

  it should "refuse HAVING shapes lead-owned SqlGroup does not yet bind" in {
    refused(
      "select g from sales group by g having count(*) > count(v) order by g",
      "that function is not supported",
      input,
    )
    refused(
      "select g from sales group by g having avg(v) > 10 order by g",
      "that function is not supported",
      input,
    )
    refused(
      "select g from sales group by g having sum(v + w) > 20 order by g",
      "that function is not supported",
      input,
    )
    refused(
      "select g from sales group by g having sum(v * 2) > 30 order by g",
      "that function is not supported",
      input,
    )
    refused(
      "select g from sales group by g having count(distinct v) > 1 order by g",
      "that function is not supported",
      input,
    )
    refused(
      "select g from sales group by g having count(distinct w) > 2 order by g",
      "that function is not supported",
      input,
    )
  }
