package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.core.internal.WideInput

/** `EXISTS` and `IN (SELECT ...)` where a filter cannot hold them: under `OR` and `NOT`. */
class TestSubqueryInOr extends AnyFlatSpec with Matchers with SqlQueryCheck:

  private def orders(rows: Int, step: Int, prefix: String): Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.nullableInts(
        s"${prefix}_cust",
        Array.tabulate(rows)(row => row * step % 40),
        Array.tabulate(rows)(row => row % 9 != 4),
      ),
      WideInput.ints(s"${prefix}_day", Array.tabulate(rows)(_ % 10)),
      WideInput.longs(s"${prefix}_long", Array.tabulate(rows)(row => (row % 7).toLong)),
    ),
    2,
  )

  private val tables: Map[String, Dataset[Row]] = Map(
    "cust" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts(
          "id",
          Array.tabulate(45)(identity),
          Array.tabulate(45)(_ % 11 != 3),
        ),
        WideInput.ints("tag", Array.tabulate(45)(_ % 7)),
      ),
      3,
    ),
    "web" -> orders(60, 7, "w"),
    "shop" -> orders(50, 3, "s"),
    "days" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("d", Array.tabulate(10)(identity)),
        WideInput.ints("year", Array.tabulate(10)(_ / 4)),
      ),
      1,
    ),
  )

  private def agree(conditions: String*): Unit =
    conditions.foreach { condition =>
      val sql = s"select id, tag from cust c where $condition order by id nulls last, tag"
      withClue(sql)(duckPaths(sql, tables))
    }

  private val web = "exists (select * from web where w_cust = c.id and w_day < 3)"
  private val shop =
    "exists (select * from shop, days where s_cust = c.id and s_day = d and year = 1)"

  "EXISTS inside an OR" should "agree with DuckDB" in {
    agree(
      s"$web or $shop",
      s"$web or tag = 2",
      s"not $web or tag = 2",
      s"not ($web or $shop)",
      s"tag < 5 and ($web or $shop)",
      s"$shop and ($web or tag > 4)",
      s"($web and tag > 1) or ($shop and tag < 3)",
      s"$web or $web or tag = 0",
    )
  }

  "EXISTS tied by several equalities, or by none" should "agree with DuckDB" in {
    agree(
      "exists (select * from web where w_cust = c.id and w_day = c.tag)",
      "not exists (select * from web where w_cust = c.id and w_day = c.tag)",
      "exists (select * from web where w_day = c.tag and w_long = c.id)",
      "exists (select * from web where w_day = c.id and w_long = c.tag) or tag = 1",
      "not exists (select * from web where w_cust = c.id and w_long = c.tag) or tag = 1",
      "exists (select * from web where w_day > 3) or tag = 1",
      "exists (select * from web where w_day > 30) or tag = 1",
      "not exists (select * from web where w_day > 30) and tag = 1",
    )
  }

  "IN of a subquery inside an OR" should "agree with DuckDB, nulls included" in {
    val some = "select w_cust from web where w_day = 2 and w_cust is not null"
    val holed = "select w_cust from web where w_day < 5"
    val none = "select w_cust from web where w_day > 50"
    for (inner <- Vector(some, holed, none)) do
      agree(
        s"id in ($inner) or tag = 2",
        s"id not in ($inner) or tag = 2",
        s"not (id in ($inner) or tag = 2)",
        s"not (id not in ($inner) or tag = 2)",
        s"not (id in ($inner) and tag < 4)",
      )
  }

  it should "take joins, groups, unions and computed keys" in {
    agree(
      "id in (select w_cust from web, days where w_day = d and year = 0) or tag = 2",
      "id in (select s_cust from shop group by s_cust having count(*) > 1) or tag = 2",
      "id in (select w_cust from web where w_day = 1 union select s_cust from shop where s_day = 1) or tag = 2",
      "id + 1 in (select max(w_cust) from web) or tag = 2",
      s"id in (select w_cust from web where w_day = 1) or $shop",
    )
  }

  "a link to the outer row that every arm of an OR repeats" should "agree with DuckDB" in {
    agree(
      "(select count(*) from web where (w_cust = c.id and w_day = 2) or (w_cust = c.id and w_day = 5)) > 0",
      "(select count(*) from web where (w_cust = c.id and w_day = 2) or (c.id = w_cust)) > 1",
      "(select sum(w_day) from web where ((w_cust = c.id and w_day = 2) or (w_cust = c.id and w_long > 3)) and w_day < 8) > 3",
      "exists (select * from web where (w_cust = c.id and w_day = 2) or (w_cust = c.id and w_day is null) or (w_cust = c.id and w_long = 1))",
      "not exists (select * from web where (w_cust = c.id and w_day = 2) or (w_cust = c.id and w_long = 1))",
      "tag in (select w_day from web where (w_cust = c.id and w_long < 3) or (w_cust = c.id and w_long > 5))",
    )
    refused(
      "select id from cust c where (select count(*) from web where (w_cust = c.id and w_day = 2) or w_day = 5) > 0",
      "a correlated subquery is not supported",
      tables,
    )
  }

  "an EXISTS with an inequality inside an OR" should "be refused by name" in {
    refused(
      "select id from cust c where tag = 1 or " +
        "exists (select * from web where w_cust = c.id and w_day <> c.tag)",
      "EXISTS is not supported",
      tables,
    )
  }
