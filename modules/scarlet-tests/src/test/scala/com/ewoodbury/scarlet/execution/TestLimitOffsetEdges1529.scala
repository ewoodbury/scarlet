package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

final class TestLimitOffsetEdges1529 extends AnyFlatSpec with Matchers with SqlBatch with SqlQueryCheck:

  private def table(rows: Int): Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", Array.tabulate(rows)(identity)),
        WideInput.ints("k", Array.tabulate(rows)(i => (i * 7919) % 997)),
        WideInput.ints("v", Array.tabulate(rows)(i => (i * 37) % 1009)),
      ),
      4,
    )

  private def runWith(conf: EngineConfig, tables: Map[String, Dataset[Row]], sql: String) =
    EngineConfig.set(conf)
    try
      Sql.run(sql, tables) match
        case QueryResult.Rows(ds) => ds.collect().toList.map(_.cells)
        case other => fail(s"expected rows for $sql, found $other")
    finally EngineConfig.set(base)

  private def agree(conf: EngineConfig, tables: Map[String, Dataset[Row]], sql: String): Unit =
    val wanted = DuckConformance.query(sql, tables)
    sameRows(runWith(conf, tables, sql), wanted) shouldBe true

  private val spillConf = base.copy(spillEnabled = true, spillBudgetBytes = 1L)

  "empty and one-row inputs" should "agree with DuckDB" in {
    Vector(0, 1, 2).foreach { n =>
      val tables = Map("t" -> table(n))
      Vector(base, spillConf).foreach { conf =>
        agree(conf, tables, "select id, v from t order by v asc, id asc limit 2 offset 1")
        agree(conf, tables, "select id, v from t order by v asc, id asc limit 0 offset 0")
        agree(conf, tables, "select id, v from t order by v asc, id asc limit 2 offset 5")
        agree(conf, tables, "select id, v from t limit 1 offset 1")
        agree(conf, tables, "select k from t order by k asc limit 1 offset 1")
      }
    }
  }

  "distinct with only selected order keys" should "agree with DuckDB" in {
    val tables = Map("t" -> table(3000))
    Vector(base, spillConf).foreach { conf =>
      agree(conf, tables, "select distinct k from t order by k asc limit 5 offset 2")
      agree(conf, tables, "select distinct k from t order by k desc limit 5 offset 2")
      agree(conf, tables, "select distinct k from t order by k asc limit 0 offset 2")
    }
  }

  "cte and union branch limits" should "agree with DuckDB" in {
    val tables = Map("t" -> table(3000))
    Vector(base, spillConf).foreach { conf =>
      agree(conf, tables, "with s as (select id, v from t order by v asc, id asc limit 100 offset 5) select id, v from s order by v asc, id asc limit 10 offset 3")
      agree(conf, tables, "(select id, v from t order by v asc, id asc limit 10 offset 3) union all (select id, v from t order by v desc, id asc limit 10 offset 3)")
    }
  }

  "huge offsets" should "agree with DuckDB" in {
    val tables = Map("t" -> table(3000))
    Vector(base, spillConf).foreach { conf =>
      agree(conf, tables, "select id, v from t order by v asc, id asc limit 5 offset 2147483647")
      agree(conf, tables, "select id, v from t order by v asc, id asc limit 2147483647 offset 5")
      agree(conf, tables, "select id, v from t order by v asc, id asc limit 5 offset 3000")
    }
  }

end TestLimitOffsetEdges1529
