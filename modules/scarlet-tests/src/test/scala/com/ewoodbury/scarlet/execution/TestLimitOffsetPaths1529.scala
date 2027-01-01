package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

final class TestLimitOffsetPaths1529 extends AnyFlatSpec with Matchers with SqlBatch with SqlQueryCheck:

  private val n = 3000
  private val t: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array.tabulate(n)(identity)),
      WideInput.nullableInts("k", Array.tabulate(n)(i => (i * 7919) % 997), Array.tabulate(n)(i => i % 13 != 0)),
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

  private val configs: Vector[(String, EngineConfig)] = Vector(
    "row-path" -> base.copy(columnarExecution = false),
    "row-path-spill" -> base.copy(columnarExecution = false, spillEnabled = true, spillBudgetBytes = 1L),
    "no-optimize" -> base.copy(optimize = false),
    "no-optimize-spill" -> base.copy(optimize = false, spillEnabled = true, spillBudgetBytes = 1L),
    "no-optimize-row" -> base.copy(optimize = false, columnarExecution = false),
  )

  "row path and unoptimized plans" should "agree with DuckDB" in {
    val queries = Vector(
      "select id, v from t order by v asc, id asc limit 10 offset 5",
      "select id, v from t order by v desc, id asc limit 10 offset 2990",
      "select id, v from t order by k asc, id asc limit 10 offset 5",
      "select id, v from t order by k desc nulls first, id asc limit 10 offset 5",
      "select id, s from t order by s asc, id asc limit 10 offset 5",
      "select id, v from t order by d asc, id asc limit 10 offset 5",
      "select id, v from t order by v asc, id asc limit 0 offset 5",
      "select id, v from t order by v asc, id asc limit 10 offset 3000",
      "select v from t order by v asc limit 5 offset 3",
      "select id, v from (select id, v from t order by v asc, id asc limit 100 offset 5) sub order by v asc, id asc limit 10 offset 3",
      "with s as (select id, v from t order by v asc, id asc limit 100 offset 5) select id, v from s order by v asc, id asc limit 10 offset 3",
      "select k, count(*) as n from t group by k order by n desc, k asc limit 5 offset 2",
      "select distinct k from t order by k asc limit 5 offset 2",
      "select id, v from t where v > 20 order by v asc, id asc limit 10 offset 5",
    )
    queries.foreach { sql =>
      val wanted = DuckConformance.query(sql, tables)
      configs.foreach { case (name, conf) =>
        withClue(s"$sql under $name: ") {
          sameRows(runWith(conf, sql), wanted) shouldBe true
        }
      }
    }
  }

end TestLimitOffsetPaths1529
