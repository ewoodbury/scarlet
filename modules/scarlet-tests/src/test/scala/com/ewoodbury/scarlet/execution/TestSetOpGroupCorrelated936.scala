package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 936: set operations under GROUP BY and correlated subqueries over nulls. A
 * UNION/EXCEPT in a derived table that is then grouped, GROUP BY results combined by UNION ALL,
 * and correlated EXISTS / scalar subqueries whose correlation key is null. Every query runs
 * through [[SqlQueryCheck.agreePaths]] (optimize on and off, the row path, and the DuckDB oracle).
 * Sale 4 has a null key and sale 5 a null group.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals", "org.wartremover.warts.IsInstanceOf"))
final class TestSetOpGroupCorrelated936 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val tables: Map[String, Dataset[Row]] = Map(
    "sales" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2, 3, 4, 5)),
        WideInput.nullableStrings(
          "g",
          Array("a", "a", "b", "b", ""),
          Array(true, true, true, true, false),
        ),
        WideInput.nullableInts(
          "k",
          Array(10, 20, 10, 0, 30),
          Array(true, true, true, false, true),
        ),
        WideInput.nullableInts(
          "v",
          Array(5, 15, 7, 0, 9),
          Array(true, true, true, false, true),
        ),
      ),
      1,
    ),
    "other" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array(10, 20, 40)),
        WideInput.strings("g", Array("a", "c", "b")),
        WideInput.ints("v", Array(100, 200, 300)),
      ),
      1,
    ),
  )

  "a union in a derived table" should "group the distinct groups" in {
    val _ = agreePaths(
      "select g, count(*) as n from (select g from sales union select g from other) as u " +
        "group by g order by g",
      List(
        Vector(Cell.Utf8("a"), Cell.Int64(1)),
        Vector(Cell.Utf8("b"), Cell.Int64(1)),
        Vector(Cell.Utf8("c"), Cell.Int64(1)),
        Vector(Cell.Null, Cell.Int64(1)),
      ),
      tables,
    )
  }

  "an except in a derived table" should "group only the groups sales has alone" in {
    val _ = agreePaths(
      "select g, count(*) as n from (select g from sales except select g from other) as u " +
        "group by g order by g",
      List(
        Vector(Cell.Null, Cell.Int64(1)),
      ),
      tables,
    )
  }

  "group by results" should "combine by union all" in {
    val _ = agreePaths(
      "select g, s from (select g, sum(v) as s from sales group by g union all " +
        "select g, sum(v) as s from other group by g) as u order by g, s",
      List(
        Vector(Cell.Utf8("a"), Cell.Int64(20)),
        Vector(Cell.Utf8("a"), Cell.Int64(100)),
        Vector(Cell.Utf8("b"), Cell.Int64(7)),
        Vector(Cell.Utf8("b"), Cell.Int64(300)),
        Vector(Cell.Utf8("c"), Cell.Int64(200)),
        Vector(Cell.Null, Cell.Int64(9)),
      ),
      tables,
    )
  }

  // SELECT-list subquery forms are refused by name: EXISTS and IN over a subquery are bound
  // only as WHERE predicates (see the two tests after these). The correlated count(*) below is
  // supported since assignment 981, so it pins the DuckDB values instead of a refusal.
  "exists" should "be refused in a select list" in {
    refused(
      "select s.id, exists (select * from other o where o.k = s.k) as hit from sales s",
      "that SQL syntax is not supported",
      tables,
    )
  }

  "a scalar subquery" should "count the matching rows per key, zero for a null or unmatched key" in {
    val _ = agreePaths(
      "select s.id, (select count(*) from other o where o.k = s.k) as n from sales s order by s.id",
      List(
        Vector(Cell.Int32(1), Cell.Int64(1L)),
        Vector(Cell.Int32(2), Cell.Int64(1L)),
        Vector(Cell.Int32(3), Cell.Int64(1L)),
        Vector(Cell.Int32(4), Cell.Int64(0L)),
        Vector(Cell.Int32(5), Cell.Int64(0L)),
      ),
      tables,
    )
  }

  "in" should "be refused in a select list over a subquery" in {
    refused(
      "select s.id, s.k in (select o.k from other o) as hit from sales s",
      "a parenthesized query is not supported",
      tables,
    )
  }

  "exists" should "be false for a null correlation key in a filter" in {
    val _ = agreePaths(
      "select s.id from sales s where exists (select * from other o where o.k = s.k) " +
        "order by s.id",
      List(
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(2)),
        Vector(Cell.Int32(3)),
      ),
      tables,
    )
  }

  "in" should "exclude a null key in a filter" in {
    val _ = agreePaths(
      "select s.id from sales s where s.k in (select o.k from other o) order by s.id",
      List(
        Vector(Cell.Int32(1)),
        Vector(Cell.Int32(2)),
        Vector(Cell.Int32(3)),
      ),
      tables,
    )
  }
