package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 956: CTE reuse against the DuckDB oracle. A CTE referenced twice in one query
 * (self-join and scalar subquery), nested CTEs, an aggregating CTE feeding a join, and a CTE
 * with a filter pushed from outside. NULLs, empty inputs, and duplicate keys are included.
 * Every query runs through [[SqlQueryCheck.agreePaths]] (optimize on and off, the row path,
 * and the DuckDB oracle).
 */
final class TestCteReuseJoins956 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val tables: Map[String, Dataset[Row]] = Map(
    "customers" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("cid", Array(1, 2, 3, 4, 5)),
        WideInput.strings("region", Array("eu", "us", "eu", "us", "eu")),
      ),
      1,
    ),
    "orders" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2, 3, 4, 5, 6)),
        WideInput.nullableInts(
          "cid",
          Array(1, 1, 2, 3, 0, 4),
          Array(true, true, true, true, false, true),
        ),
        WideInput.nullableInts(
          "amount",
          Array(10, 20, 0, 40, 50, 60),
          Array(true, true, false, true, true, true),
        ),
        WideInput.ints("qty", Array(1, 2, 3, 4, 5, 6)),
      ),
      1,
    ),
  )

  "a cte" should "refuse a self-join when referenced twice on the equi key" in {
    // DuckDB returns (1, 2), (2, 1), (3, 3), (4, 4), (6, 6). The columnar fallback
    // rejects the joined frame because both sides carry the same column names;
    // recorded in Results. The row path is not reached by agreePaths here.
    refusedAtCollect(
      "with o as (select * from orders) select a.id, b.id from o a join o b " +
        "on a.cid = b.cid order by a.id, b.id",
      "column names must be unique",
      tables,
    )
  }

  "a cte" should "refuse a self-join whose ON adds a two-sided comparison" in {
    // DuckDB returns (1, 2): same-cid pairs with a.id < b.id. Scarlet refuses in
    // SqlFrom.narrow, which only pushes one-sided conjuncts; recorded in Results.
    refused(
      "with o as (select * from orders) select a.id, b.id from o a join o b " +
        "on a.cid = b.cid and a.id < b.id order by a.id",
      "JOIN is not supported",
      tables,
    )
  }

  "nested ctes" should "chain filters" in {
    val _ = agreePaths(
      "with all_o as (select * from orders), big as (select * from all_o where amount > 15), " +
        "huge as (select * from big where qty > 3) select id, amount from huge order by id",
      List(
        Vector(Cell.Int32(4), Cell.Int32(40)),
        Vector(Cell.Int32(5), Cell.Int32(50)),
        Vector(Cell.Int32(6), Cell.Int32(60)),
      ),
      tables,
    )
  }

  "an aggregating cte" should "feed a join, dropping the null-key group" in {
    val _ = agreePaths(
      "with per as (select cid, count(*) as n, sum(amount) as s from orders group by cid) " +
        "select c.region, p.n, p.s from per p join customers c on p.cid = c.cid order by p.cid",
      List(
        Vector(Cell.Utf8("eu"), Cell.Int64(2L), Cell.Int64(30L)),
        Vector(Cell.Utf8("us"), Cell.Int64(1L), Cell.Null),
        Vector(Cell.Utf8("eu"), Cell.Int64(1L), Cell.Int64(40L)),
        Vector(Cell.Utf8("us"), Cell.Int64(1L), Cell.Int64(60L)),
      ),
      tables,
    )
  }

  "a cte" should "take a filter pushed from outside" in {
    val _ = agreePaths(
      "with all_o as (select * from orders) select id, amount from all_o " +
        "where amount > 15 order by id",
      List(
        Vector(Cell.Int32(2), Cell.Int32(20)),
        Vector(Cell.Int32(4), Cell.Int32(40)),
        Vector(Cell.Int32(5), Cell.Int32(50)),
        Vector(Cell.Int32(6), Cell.Int32(60)),
      ),
      tables,
    )
  }

  "a cte" should "keep a filter inside the definition" in {
    val _ = agreePaths(
      "with big as (select * from orders where qty >= 4) select id, qty from big order by id",
      List(
        Vector(Cell.Int32(4), Cell.Int32(4)),
        Vector(Cell.Int32(5), Cell.Int32(5)),
        Vector(Cell.Int32(6), Cell.Int32(6)),
      ),
      tables,
    )
  }

  "nested ctes" should "aggregate in the middle level" in {
    val _ = agreePaths(
      "with all_o as (select * from orders), big as (select * from all_o where amount > 15), " +
        "per as (select cid, count(*) as n from big group by cid) select cid, n from per order by cid",
      List(
        Vector(Cell.Int32(1), Cell.Int64(1L)),
        Vector(Cell.Int32(3), Cell.Int64(1L)),
        Vector(Cell.Int32(4), Cell.Int64(1L)),
        Vector(Cell.Null, Cell.Int64(1L)),
      ),
      tables,
    )
  }

  "a cte" should "be read by a scalar subquery for each outer row" in {
    val _ = agreePaths(
      "with per as (select cid, count(*) as n from orders group by cid) " +
        "select c.cid, (select p.n from per p where p.cid = c.cid) as n " +
        "from customers c order by c.cid",
      List(
        Vector(Cell.Int32(1), Cell.Int64(2L)),
        Vector(Cell.Int32(2), Cell.Int64(1L)),
        Vector(Cell.Int32(3), Cell.Int64(1L)),
        Vector(Cell.Int32(4), Cell.Int64(1L)),
        Vector(Cell.Int32(5), Cell.Null),
      ),
      tables,
    )
  }

  "an empty cte" should "produce no rows" in {
    val _ = agreePaths(
      "with none_o as (select * from orders where amount > 1000) select id from none_o order by id",
      List.empty,
      tables,
    )
  }

  "an aggregating cte" should "join back to orders, duplicating grouped rows" in {
    val _ = agreePaths(
      "with per as (select cid, count(*) as n, sum(qty) as q from orders group by cid) " +
        "select o.id, p.n, p.q from orders o join per p on o.cid = p.cid order by o.id",
      List(
        Vector(Cell.Int32(1), Cell.Int64(2L), Cell.Int64(3L)),
        Vector(Cell.Int32(2), Cell.Int64(2L), Cell.Int64(3L)),
        Vector(Cell.Int32(3), Cell.Int64(1L), Cell.Int64(3L)),
        Vector(Cell.Int32(4), Cell.Int64(1L), Cell.Int64(4L)),
        Vector(Cell.Int32(6), Cell.Int64(1L), Cell.Int64(6L)),
      ),
      tables,
    )
  }

  "an aggregating cte" should "left join, keeping customers with no orders" in {
    val _ = agreePaths(
      "with per as (select cid, count(*) as n from orders group by cid) " +
        "select c.cid, p.n from customers c left join per p on p.cid = c.cid order by c.cid",
      List(
        Vector(Cell.Int32(1), Cell.Int64(2L)),
        Vector(Cell.Int32(2), Cell.Int64(1L)),
        Vector(Cell.Int32(3), Cell.Int64(1L)),
        Vector(Cell.Int32(4), Cell.Int64(1L)),
        Vector(Cell.Int32(5), Cell.Null),
      ),
      tables,
    )
  }

  "an aggregating cte" should "take an outer filter on the aggregate" in {
    val _ = agreePaths(
      "with per as (select cid, count(*) as n from orders group by cid) " +
        "select cid, n from per where n > 1 order by cid",
      List(Vector(Cell.Int32(1), Cell.Int64(2L))),
      tables,
    )
  }

  "a cte" should "double rows through union all inside the definition" in {
    val _ = agreePaths(
      "with dup as (select * from orders union all select * from orders) " +
        "select cid, count(*) as n from dup group by cid order by cid",
      List(
        Vector(Cell.Int32(1), Cell.Int64(4L)),
        Vector(Cell.Int32(2), Cell.Int64(2L)),
        Vector(Cell.Int32(3), Cell.Int64(2L)),
        Vector(Cell.Int32(4), Cell.Int64(2L)),
        Vector(Cell.Null, Cell.Int64(2L)),
      ),
      tables,
    )
  }

  "an aggregating cte" should "support an anti-join idiom over the padded side" in {
    val _ = agreePaths(
      "with per as (select cid, count(*) as n from orders group by cid) " +
        "select c.cid from customers c left join per p on p.cid = c.cid " +
        "where p.n is null order by c.cid",
      List(Vector(Cell.Int32(5))),
      tables,
    )
  }

  "nested ctes" should "filter the inner level before aggregating" in {
    val _ = agreePaths(
      "with all_o as (select * from orders), big as (select * from all_o where amount > 15), " +
        "per as (select cid, count(*) as n from big group by cid) " +
        "select cid, n from per where n >= 1 order by cid",
      List(
        Vector(Cell.Int32(1), Cell.Int64(1L)),
        Vector(Cell.Int32(3), Cell.Int64(1L)),
        Vector(Cell.Int32(4), Cell.Int64(1L)),
        Vector(Cell.Null, Cell.Int64(1L)),
      ),
      tables,
    )
  }
