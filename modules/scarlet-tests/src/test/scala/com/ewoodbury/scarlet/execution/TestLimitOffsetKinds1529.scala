package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

final class TestLimitOffsetKinds1529 extends AnyFlatSpec with Matchers with SqlBatch with SqlQueryCheck:

  private val n = 3000
  private val t: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array.tabulate(n)(identity)),
      WideInput.decimals("amt", 10, 2, Array.tabulate(n)(i => (i % 997) * 100L)),
      WideInput.floats("f", Array.tabulate(n)(i => (i % 997) * 0.25f)),
      WideInput.dates("d", Array.tabulate(n)(i => (i % 365) - 182)),
      WideInput.timestamps("ts", Array.tabulate(n)(i => (i % 2003) * 1000L)),
      WideInput.times("tm", Array.tabulate(n)(i => (i % 86400) * 1000L)),
      WideInput.ints("v", Array.tabulate(n)(i => (i * 37) % 1009)),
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

  "kinds with limit and offset" should "agree with DuckDB, spill on and off" in {
    val queries = Vector(
      "select id, amt from t order by amt asc, id asc limit 10 offset 5",
      "select id, amt from t order by amt desc, id asc limit 10 offset 5",
      "select id, d from t order by d asc, id asc limit 10 offset 5",
      "select id, d from t order by d desc, id asc limit 10 offset 5",
      "select id, ts from t order by ts asc, id asc limit 10 offset 5",
      "select id, ts from t order by ts desc, id asc limit 10 offset 5",
      "select id, tm from t order by tm asc, id asc limit 10 offset 5",
      "select id, tm from t order by tm desc, id asc limit 10 offset 5",
      "select id, v from t order by case when v > 500 then 1 else 0 end, v asc, id asc limit 10 offset 5",
      "select id, v from t order by case when v > 500 then 1 else 0 end desc, v asc, id asc limit 10 offset 5",
    )
    queries.foreach { sql =>
      val wanted = DuckConformance.query(sql, tables)
      sameRows(runWith(base, sql), wanted) shouldBe true
      sameRows(runWith(spillConf, sql), wanted) shouldBe true
    }
  }

end TestLimitOffsetKinds1529
