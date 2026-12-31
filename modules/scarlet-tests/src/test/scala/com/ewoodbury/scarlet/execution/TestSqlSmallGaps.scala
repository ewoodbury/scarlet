package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.internal.{WideFields, WideInput}
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind, Row}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Shapes that the TPC-DS queries need: names of joined keys, decimal sizes, and `IN` in an `OR`.
 */
class TestSqlSmallGaps extends AnyFlatSpec with Matchers with SqlQueryCheck:

  private def decimals(
      name: String,
      precision: Int,
      scale: Int,
      values: Option[Long]*,
  ): WideInput =
    WideInput.ofCells(
      ColumnField(name, ColumnKind.Decimal(precision, scale)),
      values.toVector.map(_.fold[Cell](Cell.Null)(Cell.Decimal(precision, scale, _))),
    )

  private val tables: Map[String, Dataset[Row]] = Map(
    "sales" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableInts(
          "store_ref",
          Array(1, 1, 2, 3, 0, 2),
          Array(true, true, true, true, false, true),
        ),
        WideInput
          .strings("zip", Array("85669-1", "12345-2", "86197-3", "00000-4", "85669-5", "9")),
        WideInput.strings("e3", Array("a", "b", "c", "d", "e", "f")),
        decimals("price", 7, 2, Some(1234L), Some(-1235L), Some(5L), None, Some(99999L), Some(0L)),
        decimals("fee", 5, 3, None, Some(1500L), None, Some(-2500L), Some(10L), Some(0L)),
      ),
      2,
    ),
    "store" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("Store_id", Array(1, 2, 3, 4)),
        WideInput.strings("state", Array("TN", "CA", "TN", "WA")),
      ),
      1,
    ),
  )

  private def agree(queries: String*): Unit =
    queries.foreach(sql => withClue(sql)(duckPaths(sql, tables)))

  private def names(sql: String): Vector[String] = Sql.run(sql, tables) match
    case QueryResult.Rows(rows) =>
      WideFields.known(rows.plan).map(_.map(_.name)).getOrElse(fail("no columns"))
    case QueryResult.Value(_, _) => fail("expected rows")

  "the other key of an inner join" should "keep its own name" in {
    val from = "from sales join store on store_ref = store_id"
    names(s"select store_id, price $from") shouldBe Vector("Store_id", "price")
    names(s"select store_ref, store_id $from") shouldBe Vector("store_ref", "Store_id")
    names(s"select store_id, count(*) as c $from group by store_id") shouldBe
      Vector("Store_id", "c")
    names(s"select store_id as s, count(*) as c $from group by store_id") shouldBe Vector("s", "c")
  }

  it should "be readable by that name from outside" in {
    agree(
      "select q.store_id, c from (select store_id, count(*) as c from sales, store " +
        "where store_ref = store_id group by store_id) q order by q.store_id",
      "with s as (select store_id, sum(price) as p from sales, store where store_ref = store_id " +
        "group by store_id) select state, s.store_id, p from store left join s " +
        "on store.store_id = s.store_id order by state, p nulls last",
      "select store_id from sales join store on store_ref = store_id order by store_id",
    )
  }

  "a decimal cast to another size" should "round and widen as DuckDB does" in {
    agree(
      "select e3, cast(price as decimal(12, 2)) as c from sales order by e3",
      "select e3, cast(price as decimal(12, 4)) as c from sales order by e3",
      "select e3, cast(price as decimal(7, 1)) as c from sales order by e3",
      "select e3, cast(price as decimal(7, 0)) as c from sales order by e3",
      "select e3, cast(price as decimal(7, 2)) as c from sales order by e3",
      "select e3, cast(fee as decimal(4, 1)) as c from sales order by e3",
      "select avg(cast(price as decimal(12, 2))) as a from sales",
    )
  }

  it should "fail when a value does not fit" in {
    val thrown = the[Exception] thrownBy rows(
      "select e3, cast(price as decimal(4, 2)) as c from sales order by e3",
      tables,
      optimize = true,
    )
    withClue(thrown)(Option(thrown.getMessage).exists(_.contains("999.99")) shouldBe true)
  }

  "coalesce of two decimal sizes" should "keep the digits of both" in {
    agree(
      "select e3, coalesce(price, 0.0) as c from sales order by e3",
      "select e3, coalesce(price, 1.257) as c from sales order by e3",
      "select e3, coalesce(price, fee) as c, coalesce(fee, price) as d from sales order by e3",
      "select e3, price - coalesce(fee, 0.0) as c from sales order by e3",
    )
  }

  "IN of a computed text inside an OR" should "agree with DuckDB" in {
    agree(
      "select e3 from sales where substring(zip, 1, 5) in ('85669', '86197') or price > 5 " +
        "order by e3",
      "select e3 from sales, store where store_ref = store_id and " +
        "(substring(zip, 1, 5) in ('85669', '86197') or state in ('CA', 'WA') or price > 500) " +
        "order by e3",
      "select e3 from sales where substring(zip, 1, 5) not in ('85669', '86197') or price > 5 " +
        "order by e3",
      "select e3 from sales where store_ref + 1 in (2, null) or price > 5 order by e3",
    )
  }

  "HAVING against arithmetic on a subquery" should "agree with DuckDB" in {
    agree(
      "select store_ref, avg(price) as a from sales group by store_ref " +
        "having avg(price) > 0.9 * (select avg(price) from sales where price < 100) " +
        "order by store_ref nulls last",
      "select store_ref, sum(price) as a from sales group by store_ref " +
        "having sum(price) > (select min(fee) from sales) + 1 order by store_ref nulls last",
    )
  }

  "a table column named like a computed one" should "not collide with it" in {
    agree(
      "select e3, price + 1 as a, price + 2 as b, price + 3 as c, price + 4 as d, " +
        "price + 5 as f from sales order by e3",
      "select e3, store_ref + 1 as a, count(*) as c from sales group by e3, store_ref + 1 " +
        "order by e3",
    )
  }
