package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, Row}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1177: `IN` and `NOT IN` subqueries (semi and anti shapes) where the inner side has
 * NULLs, duplicates or is empty, including cases over an in-memory table of 200,000 rows. Every
 * query runs through [[SqlQueryCheck.duckPaths]] (optimize on and off, the row path, and DuckDB on
 * the same tables), with scalar counts through the DuckDB oracle directly. Assignment 697 covers
 * the small NULL/duplicate/empty shapes and 802 the inner `WHERE` filter on a self-reference; this
 * suite adds inner aggregates, `DISTINCT`, filtered inners over a 200,000-row outer table, and a
 * self-referencing inner over the large table.
 *
 * An `ORDER BY` inside an `IN` subquery and string-key membership are refused by name; the string
 * shapes are left `pending` by 902 and pinned here as refusals instead.
 */
final class TestInSubqueryLarge1177 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private def nints(name: String, values: Array[Int], present: Array[Boolean]): WideInput =
    WideInput.nullableInts(name, values, present)

  private val bigRows = 200000

  private val tables: Map[String, Dataset[Row]] = Map(
    "lft" -> DatasetPlans.ofColumns(
      Vector(
        nints(
          "id",
          Array(1, 1, 2, 3, 0, 4, 5, 6),
          Array(true, true, true, true, false, true, true, true),
        ),
        WideInput.ints("v", Array(10, 20, 30, 40, 50, 60, 70, 80)),
      ),
      1,
    ),
    "rgt" -> DatasetPlans.ofColumns(
      Vector(
        nints("id", Array(1, 2, 2, 0, 4, 0), Array(true, true, true, false, true, false)),
        WideInput.ints("v", Array(100, 200, 210, 300, 400, 410)),
      ),
      1,
    ),
    "names" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableStrings(
          "name",
          Array("a", "b", "c", "a", "d"),
          Array(true, true, true, true, false),
        ),
      ),
      1,
    ),
    "tags" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableStrings(
          "name",
          Array("a", "b", "a", "e"),
          Array(true, true, true, false),
        ),
      ),
      1,
    ),
    "empty" -> DatasetPlans.ofColumns(Vector(WideInput.ints("id", Array.empty[Int])), 1),
    "pick" -> DatasetPlans.ofColumns(
      Vector(
        nints(
          "k",
          Array.tabulate(205)(i => i % 50),
          Array.tabulate(205)(i => i != 100),
        ),
      ),
      1,
    ),
    "pickClean" -> DatasetPlans.ofColumns(
      Vector(WideInput.ints("k", Array.tabulate(100)(i => i % 25))),
      1,
    ),
    "big" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array.tabulate(bigRows)(i => i % 5000)),
        WideInput.ints("g", Array.tabulate(bigRows)(i => i % 7)),
        WideInput.ints("v", Array.tabulate(bigRows)(i => i % 97)),
      ),
      1,
    ),
  )

  private def agree(sql: String): Unit =
    val (scarlet, _) = duckPaths(sql, tables)
    val _ = scarlet

  /** Ungrouped aggregate queries return a scalar `Value` for a lone count. */
  private def agreeScalar(sql: String): Unit =
    val fromDuck = DuckConformance.query(sql, tables, Set.empty)
    fromDuck should have length 1
    val fromScarlet = Sql.run(sql, tables) match
      case QueryResult.Value(Some(value), _) => List(Vector(Cell.Int64(value)))
      case QueryResult.Value(None, _) => fail("expected a scalar value")
      case QueryResult.Rows(rows) => rows.collect().toList.map(_.cells)
    sameRows(fromScarlet, fromDuck) shouldBe true

  "IN and NOT IN" should "match a subquery holding NULLs and duplicates" in {
    agree("select id from lft where id in (select id from rgt) order by id, v")
    agree("select id from lft where id not in (select id from rgt) order by id, v")
  }

  it should "keep the inner filter inner" in {
    agree("select id from lft where id in (select id from rgt where v > 150) order by id, v")
    agree("select id from lft where id not in (select id from rgt where v > 150) order by id, v")
    agree("select id from lft where id not in (select id from rgt where v > 250) order by id, v")
  }

  it should "match an inner aggregate and a DISTINCT inner" in {
    agree(
      "select id from lft where id in (select id from rgt group by id having count(*) > 1) " +
        "order by id, v",
    )
    agree("select id from lft where id in (select distinct id from rgt) order by id, v")
  }

  it should "match an empty subquery" in {
    agree("select id from lft where id in (select id from empty) order by id, v")
    agree("select id from lft where id not in (select id from empty) order by id, v")
  }

  it should "count through an IN subquery" in {
    agreeScalar("select count(*) from lft where id in (select id from rgt)")
    agreeScalar("select count(*) from lft where id not in (select id from rgt where v > 250)")
  }

  "an ORDER BY inside an IN subquery" should "be refused by name" in {
    refusedAtCollect(
      "select id from lft where id in (select id from rgt order by v desc limit 2) order by id, v",
      "ORDER BY is not supported",
      tables,
    )
  }

  "string-key membership" should "be refused by name" in {
    refusedAtCollect(
      "select name from names where name in (select name from tags) order by name",
      "a join key must be an int",
      tables,
    )
    refusedAtCollect(
      "select name from names where name not in (select name from tags) order by name",
      "a join key must be an int",
      tables,
    )
  }

  "IN over 200,000 rows" should "match a small inner with NULLs and duplicates" in {
    agreeScalar("select count(*) from big where k in (select k from pick)")
    agreeScalar("select count(*) from big where k not in (select k from pick)")
  }

  it should "match a small inner without NULLs" in {
    agreeScalar("select count(*) from big where k in (select k from pickClean)")
    agreeScalar("select count(*) from big where k not in (select k from pickClean)")
  }

  it should "match a filtered inner" in {
    agreeScalar("select count(*) from big where k in (select k from pick where k % 2 = 0)")
    agreeScalar(
      "select count(*) from big where k not in (select distinct k from pickClean where k % 2 = 0)",
    )
  }

  it should "match a self-referencing inner over the large table" in {
    agreeScalar("select count(*) from big where k in (select k from big where g = 1)")
    agreeScalar("select count(distinct k) from big where k in (select k from pickClean)")
  }

  it should "return rows in order" in {
    agree("select k from big where k in (select k from pick) order by k limit 5")
  }
