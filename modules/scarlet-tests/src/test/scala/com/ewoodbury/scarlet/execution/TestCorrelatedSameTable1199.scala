package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{Cell, Row}
import com.ewoodbury.scarlet.sql.Sql

/**
 * Assignment 1199: correlated scalar subqueries that aggregate the same table as the outer query.
 * Key-equality correlation (`t2.k = t1.k`) over `avg`/`max`/`sum`/`min`/`count(*)` works and
 * matches DuckDB. Correlation on a non-equality predicate (`t2.id > t1.id`, `t2.x > t1.x`,
 * `t2.id <> t1.id`) is refused by name in `SqlCorrelate`, which is on the unmerged
 * `fix/lead-launch-answers` branch; those shapes are pinned as refusals here rather than fixed.
 * The `outside width 2` error named in the assignment did not reproduce on this branch: every
 * key-equality shape above runs cleanly on both the columnar and row paths.
 */
final class TestCorrelatedSameTable1199 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  // t: id 1..8, k 1,1,1,2,2,3,3,4, x 10,20,30,4,8,100,200,7.
  private val tables: Map[String, Dataset[Row]] = Map(
    "t" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2, 3, 4, 5, 6, 7, 8)),
        WideInput.ints("k", Array(1, 1, 1, 2, 2, 3, 3, 4)),
        WideInput.ints("x", Array(10, 20, 30, 4, 8, 100, 200, 7)),
      ),
      1,
    ),
  )

  private def refused(sql: String, message: String): Unit =
    val thrown = intercept[IllegalArgumentException](Sql.run(sql, tables))
    thrown.getMessage should include(message)

  "avg over the same table by key equality" should "match DuckDB" in {
    agreePaths(
      "select id, x from t t1 where x > (select avg(x) from t t2 where t2.k = t1.k) order by id",
      List(
        Vector(Cell.Int32(3), Cell.Int32(30)),
        Vector(Cell.Int32(5), Cell.Int32(8)),
        Vector(Cell.Int32(7), Cell.Int32(200)),
      ),
      tables,
    )
  }

  "max over the same table by key equality" should "match DuckDB" in {
    agreePaths(
      "select id, x from t t1 where x > (select max(x) from t t2 where t2.k = t1.k) order by id",
      List.empty,
      tables,
    )
  }

  "sum and count over the same table by key equality" should "match DuckDB" in {
    agreePaths(
      "select id, x from t t1 where x > (select sum(x) from t t2 where t2.k = t1.k) order by id",
      List.empty,
      tables,
    )
    agreePaths(
      "select id, x from t t1 where (select count(*) from t t2 where t2.k = t1.k) > 1 order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int32(10)),
        Vector(Cell.Int32(2), Cell.Int32(20)),
        Vector(Cell.Int32(3), Cell.Int32(30)),
        Vector(Cell.Int32(4), Cell.Int32(4)),
        Vector(Cell.Int32(5), Cell.Int32(8)),
        Vector(Cell.Int32(6), Cell.Int32(100)),
        Vector(Cell.Int32(7), Cell.Int32(200)),
      ),
      tables,
    )
  }

  "min over the same table by key equality" should "match DuckDB" in {
    agreePaths(
      "select id, x from t t1 where x > (select min(x) from t t2 where t2.k = t1.k) order by id",
      List(
        Vector(Cell.Int32(2), Cell.Int32(20)),
        Vector(Cell.Int32(3), Cell.Int32(30)),
        Vector(Cell.Int32(5), Cell.Int32(8)),
        Vector(Cell.Int32(7), Cell.Int32(200)),
      ),
      tables,
    )
  }

  "a key-equality aggregate in the select list" should "match DuckDB" in {
    agreePaths(
      "select id, x, (select avg(x) from t t2 where t2.k = t1.k) from t t1 order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Float64(20.0)),
        Vector(Cell.Int32(2), Cell.Int32(20), Cell.Float64(20.0)),
        Vector(Cell.Int32(3), Cell.Int32(30), Cell.Float64(20.0)),
        Vector(Cell.Int32(4), Cell.Int32(4), Cell.Float64(6.0)),
        Vector(Cell.Int32(5), Cell.Int32(8), Cell.Float64(6.0)),
        Vector(Cell.Int32(6), Cell.Int32(100), Cell.Float64(150.0)),
        Vector(Cell.Int32(7), Cell.Int32(200), Cell.Float64(150.0)),
        Vector(Cell.Int32(8), Cell.Int32(7), Cell.Float64(7.0)),
      ),
      tables,
    )
  }

  "a key-equality aggregate over more than 131072 rows" should "match DuckDB" in {
    // x is k*100 + 10 on even ids and k*100 on odd ids, so avg(x) over each k group is
    // strictly between the two, and x > avg(x) holds exactly for the even ids.
    val big = Map(
      "big" -> DatasetPlans.ofColumns(
        Vector(
          WideInput.ints("id", Array.tabulate(131073)(identity)),
          WideInput.ints("k", Array.tabulate(131073)(id => id % 7)),
          WideInput.ints(
            "x",
            Array.tabulate(131073)(id => (id % 7) * 100 + (if id % 2 == 0 then 10 else 0)),
          ),
        ),
        1,
      ),
    )
    agreePaths(
      "select id, x from big b1 where x > (select avg(x) from big b2 where b2.k = b1.k) order by id limit 5",
      List(
        Vector(Cell.Int32(0), Cell.Int32(10)),
        Vector(Cell.Int32(2), Cell.Int32(210)),
        Vector(Cell.Int32(4), Cell.Int32(410)),
        Vector(Cell.Int32(6), Cell.Int32(610)),
        Vector(Cell.Int32(8), Cell.Int32(110)),
      ),
      big,
    )
  }

  "a strict inequality correlation predicate" should "be refused by name" in {
    refused(
      "select id, x from t t1 where x > (select avg(x) from t t2 where t2.k = t1.k and t2.id > t1.id) order by id",
      "a correlated subquery is not supported",
    )
  }

  "a value inequality correlation predicate" should "be refused by name" in {
    refused(
      "select id, x from t t1 where x > (select avg(x) from t t2 where t2.k = t1.k and t2.x > t1.x) order by id",
      "a correlated subquery is not supported",
    )
  }

  "a not-equal correlation predicate" should "be refused by name" in {
    refused(
      "select id, x from t t1 where x > (select avg(x) from t t2 where t2.k = t1.k and t2.id <> t1.id) order by id",
      "a correlated subquery is not supported",
    )
  }

  "a non-equality correlation predicate in the select list" should "be refused by name" in {
    refused(
      "select id, (select avg(x) from t t2 where t2.k = t1.k and t2.id > t1.id) from t t1 order by id",
      "a correlated subquery is not supported",
    )
  }
