package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Assignment 1151: select-list aliases that shadow a source column name, with the shadowed name
 * used in `WHERE`, `GROUP BY`, `HAVING` and `ORDER BY`. DuckDB resolves `WHERE` and `GROUP BY`
 * names against the source columns, and `HAVING` and `ORDER BY` against the alias. Every query
 * runs through [[SqlQueryCheck.agreePaths]] (optimize on and off, the row path, and the DuckDB
 * oracle).
 *
 * Fixture `t(id, v, w)`: (1,10,100),(2,20,200),(3,10,300),(4,30,400),(5,20,500).
 */
final class TestAliasShadowing1151 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val input: Map[String, Dataset[Row]] = Map(
    "t" -> DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2, 3, 4, 5)),
        WideInput.ints("v", Array(10, 20, 10, 30, 20)),
        WideInput.ints("w", Array(100, 200, 300, 400, 500)),
      ),
      1,
    ),
  )

  private def agree(sql: String, rows: List[Vector[Cell]]): Unit = agreePaths(sql, rows, input)

  "a select-list alias shadowing w" should "leave the source w available in the select list" in {
    agree(
      "select id, v as w, w from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int32(10), Cell.Int32(100)),
        Vector(Cell.Int32(2), Cell.Int32(20), Cell.Int32(200)),
        Vector(Cell.Int32(3), Cell.Int32(10), Cell.Int32(300)),
        Vector(Cell.Int32(4), Cell.Int32(30), Cell.Int32(400)),
        Vector(Cell.Int32(5), Cell.Int32(20), Cell.Int32(500)),
      ),
    )
  }

  "ORDER BY on a shadowed name" should "sort by the alias" in {
    agree(
      "select id, v as w from t order by w",
      List(
        Vector(Cell.Int32(1), Cell.Int32(10)),
        Vector(Cell.Int32(3), Cell.Int32(10)),
        Vector(Cell.Int32(2), Cell.Int32(20)),
        Vector(Cell.Int32(5), Cell.Int32(20)),
        Vector(Cell.Int32(4), Cell.Int32(30)),
      ),
    )
  }

  "ORDER BY on a shadowed name descending" should "sort by the alias" in {
    agree(
      "select v as w from t order by w desc",
      List(
        Vector(Cell.Int32(30)),
        Vector(Cell.Int32(20)),
        Vector(Cell.Int32(20)),
        Vector(Cell.Int32(10)),
        Vector(Cell.Int32(10)),
      ),
    )
  }

  "WHERE on a shadowed name" should "filter on the source column" in {
    agree(
      "select id, v as w from t where w > 150 order by id",
      List(
        Vector(Cell.Int32(2), Cell.Int32(20)),
        Vector(Cell.Int32(3), Cell.Int32(10)),
        Vector(Cell.Int32(4), Cell.Int32(30)),
        Vector(Cell.Int32(5), Cell.Int32(20)),
      ),
    )
  }

  "GROUP BY on a shadowed name" should "group by the source column" in {
    agree(
      "select w, count(*) from t group by w order by w",
      List(
        Vector(Cell.Int32(100), Cell.Int64(1L)),
        Vector(Cell.Int32(200), Cell.Int64(1L)),
        Vector(Cell.Int32(300), Cell.Int64(1L)),
        Vector(Cell.Int32(400), Cell.Int64(1L)),
        Vector(Cell.Int32(500), Cell.Int64(1L)),
      ),
    )
  }

  "GROUP BY by an aliased expression" should "stay refused: DuckDB returns (10,2),(20,2),(30,1)" in {
    refused(
      "select v as w, count(*) from t group by w order by w",
      "must be in the GROUP BY or inside an aggregate",
      input,
    )
  }

  "an aggregate over a shadowed name" should "sum the source column" in {
    agree(
      "select v as w, sum(w) from t group by v order by v",
      List(
        Vector(Cell.Int32(10), Cell.Int64(400L)),
        Vector(Cell.Int32(20), Cell.Int64(700L)),
        Vector(Cell.Int32(30), Cell.Int64(400L)),
      ),
    )
  }

  "HAVING on a shadowed name" should "test the alias" in {
    agree(
      "select v as w, count(*) as c from t group by v having w > 15 order by w",
      List(
        Vector(Cell.Int32(20), Cell.Int64(2L)),
        Vector(Cell.Int32(30), Cell.Int64(1L)),
      ),
    )
  }

  "HAVING on a count alias" should "stay refused: DuckDB returns no rows" in {
    refused(
      "select w, count(*) as c from t group by w having c > 1 order by w",
      "that SQL syntax is not supported",
      input,
    )
  }

  "an alias shadowing id" should "sort by the alias in ORDER BY" in {
    agree(
      "select id, v as id from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int32(10)),
        Vector(Cell.Int32(3), Cell.Int32(10)),
        Vector(Cell.Int32(2), Cell.Int32(20)),
        Vector(Cell.Int32(5), Cell.Int32(20)),
        Vector(Cell.Int32(4), Cell.Int32(30)),
      ),
    )
  }

  "an alias shadowing id in WHERE" should "filter on the source id" in {
    agree(
      "select id, v as id from t where id > 1 order by id",
      List(
        Vector(Cell.Int32(3), Cell.Int32(10)),
        Vector(Cell.Int32(2), Cell.Int32(20)),
        Vector(Cell.Int32(5), Cell.Int32(20)),
        Vector(Cell.Int32(4), Cell.Int32(30)),
      ),
    )
  }

  "an alias shadowing w in an expression" should "name the computed value" in {
    agree(
      "select id, w + v as w from t order by id",
      List(
        Vector(Cell.Int32(1), Cell.Int32(110)),
        Vector(Cell.Int32(2), Cell.Int32(220)),
        Vector(Cell.Int32(3), Cell.Int32(310)),
        Vector(Cell.Int32(4), Cell.Int32(430)),
        Vector(Cell.Int32(5), Cell.Int32(520)),
      ),
    )
  }

  "a derived-table alias" should "filter on the alias" in {
    agree(
      "select * from (select v as w from t) s where w > 15 order by w",
      List(Vector(Cell.Int32(20)), Vector(Cell.Int32(20)), Vector(Cell.Int32(30))),
    )
  }

  "a shadowed alias over an empty input" should "return no rows" in {
    agree("select id, v as w from t where v > 1000 order by w", List.empty)
  }

  "a duplicate alias" should "name both select items the same" in {
    agree(
      "select v as w, w as w from t order by id",
      List(
        Vector(Cell.Int32(10), Cell.Int32(100)),
        Vector(Cell.Int32(20), Cell.Int32(200)),
        Vector(Cell.Int32(10), Cell.Int32(300)),
        Vector(Cell.Int32(30), Cell.Int32(400)),
        Vector(Cell.Int32(20), Cell.Int32(500)),
      ),
    )
  }
