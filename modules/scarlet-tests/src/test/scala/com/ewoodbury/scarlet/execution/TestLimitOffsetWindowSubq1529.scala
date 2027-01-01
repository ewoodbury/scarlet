package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

final class TestLimitOffsetWindowSubq1529 extends AnyFlatSpec with Matchers with SqlBatch with SqlQueryCheck:

  private val n = 3000
  private val t: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array.tabulate(n)(identity)),
      WideInput.ints("k", Array.tabulate(n)(i => (i * 7919) % 997)),
      WideInput.ints("v", Array.tabulate(n)(i => (i * 37) % 1009)),
      WideInput.doubles("d", Array.tabulate(n)(i => (i % 2003) * 0.25)),
      WideInput.nullableStrings("s", Array.tabulate(n)(i => "row" + (i % 500)), Array.tabulate(n)(i => i % 19 != 0)),
    ),
    4,
  )
  private val tables: Map[String, Dataset[Row]] = Map("t" -> t)

  private def runWith(conf: EngineConfig, sql: String): List[Vector[com.ewoodbury.scarlet.core.Cell]] =
    EngineConfig.set(conf)
    try
      Sql.run(sql, tables) match
        case QueryResult.Rows(ds) => ds.collect().toList.map(_.cells)
        case other => fail(s"expected rows for $sql, found $other")
    finally EngineConfig.set(base)

  private val spillConf = base.copy(spillEnabled = true, spillBudgetBytes = 1L)

  "window plus limit and offset" should "agree with DuckDB, spill on and off" in {
    val queries = Vector(
      "select id, v, rank() over (order by v asc) as r from t order by r asc, id asc limit 10 offset 5",
      "select id, v, row_number() over (order by v asc, id asc) as r from t order by r asc limit 10 offset 5",
      "select id, v, sum(v) over (order by id asc) as s from t order by id asc limit 10 offset 5",
      "select id, v, lag(v) over (order by id asc) as p from t order by id asc limit 10 offset 5",
      "select id, k, v, rank() over (partition by k order by v asc) as r from t order by r asc, k asc, id asc limit 10 offset 5",
    )
    queries.foreach { sql =>
      val wanted = DuckConformance.query(sql, tables)
      runWith(base, sql) shouldBe wanted
      runWith(spillConf, sql) shouldBe wanted
    }
  }

  "limit inside scalar subqueries and derived tables" should "agree with DuckDB" in {
    val queries = Vector(
      "select (select v from t order by v asc, id asc limit 1 offset 0) as m from t limit 2 offset 1",
      "select id, v from (select id, v from t order by v asc, id asc limit 100 offset 5) sub order by v asc, id asc limit 10 offset 5",
      "select id, v from t order by v asc, id asc limit 5 offset 3",
    )
    queries.foreach { sql =>
      val wanted = DuckConformance.query(sql, tables)
      runWith(base, sql) shouldBe wanted
    }
  }

end TestLimitOffsetWindowSubq1529
