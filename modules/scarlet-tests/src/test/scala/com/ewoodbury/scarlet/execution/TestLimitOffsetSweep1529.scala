package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

final class TestLimitOffsetSweep1529 extends AnyFlatSpec with Matchers with SqlBatch:

  private val n = 2000
  private val ids = Array.tabulate(n)(identity)
  private val ks = Array.tabulate(n)(i => (i * 7919) % 997)
  private val kPresent = Array.tabulate(n)(i => i % 13 != 0)
  private val vs = Array.tabulate(n)(i => (i * 37) % 1009)
  private val ds = Array.tabulate(n)(i => (i % 2003) * 0.25)
  private val ss = Array.tabulate(n)(i => "row" + (i % 500))
  private val sPresent = Array.tabulate(n)(i => i % 19 != 0)

  private val t: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", ids),
      WideInput.nullableInts("k", ks, kPresent),
      WideInput.ints("v", vs),
      WideInput.doubles("d", ds),
      WideInput.nullableStrings("s", ss, sPresent),
    ),
    4,
  )
  private val u: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(WideInput.ints("k", Array.tabulate(997)(identity)), WideInput.ints("label", Array.tabulate(997)(i => i * 10))),
    2,
  )
  private val tables: Map[String, Dataset[Row]] = Map("t" -> t, "u" -> u)

  private def runWith(conf: EngineConfig, sql: String): List[Vector[com.ewoodbury.scarlet.core.Cell]] =
    EngineConfig.set(conf)
    try
      Sql.run(sql, tables) match
        case QueryResult.Rows(ds) => ds.collect().toList.map(_.cells)
        case other => fail(s"expected rows for $sql, found $other")
    finally EngineConfig.set(base)

  private val configs: Vector[(String, EngineConfig)] = Vector(
    "batch4-threads2-spill-off" -> base,
    "batch64-threads4-spill-off" -> base.copy(columnarBatchSize = 64, threadPoolSize = 4),
    "batch4-threads2-spill-on" -> base.copy(spillEnabled = true, spillBudgetBytes = 1L),
    "batch64-threads4-spill-on" -> base.copy(
      columnarBatchSize = 64,
      threadPoolSize = 4,
      spillEnabled = true,
      spillBudgetBytes = 1L,
    ),
  )

  private def agree(sql: String): Unit =
    val wanted = DuckConformance.query(sql, tables)
    configs.foreach { case (name, conf) =>
      withClue(s"$sql under $name: ") {
        runWith(conf, sql) shouldBe wanted
      }
    }

  private val queries = Vector(
    "select id, v from t order by v asc, id asc limit 10 offset 5",
    "select id, v from t order by v desc, id asc limit 10 offset 5",
    "select v from t order by k asc, id asc limit 10 offset 5",
    "select v from t order by k desc, id asc limit 10 offset 5",
    "select v from t order by k asc nulls first, id asc limit 10 offset 5",
    "select v from t order by k desc nulls first, id asc limit 10 offset 5",
    "select id, s from t order by s asc, id asc limit 10 offset 5",
    "select id, s from t order by s desc, id asc limit 10 offset 5",
    "select id, s from t order by s asc nulls first, id asc limit 10 offset 5",
    "select id, s from t order by s desc nulls first, id asc limit 10 offset 5",
    "select id, d from t order by d asc, id asc limit 10 offset 5",
    "select id, d from t order by d desc, id asc limit 10 offset 5",
    "select id, v from t order by v * 2 asc, id asc limit 10 offset 5",
    "select id, v as doubled from t order by doubled desc, id asc limit 10 offset 5",
    "select v from t order by v asc, k desc limit 10 offset 5",
    "select v from t order by v desc, k desc limit 10 offset 5",
    "select id, v from t order by id limit 10 offset 1995",
    "select id, v from t order by id limit 10 offset 2000",
    "select id, v from t order by id limit 0 offset 5",
    "select id, v from t where v > 500 order by v asc, id asc limit 10 offset 5",
    "select id, v, u.label from t join u on t.k = u.k order by t.v asc, t.id asc limit 10 offset 5",
    "select id, v, u.label from t left join u on t.k = u.k order by t.v desc, t.id asc limit 10 offset 5",
    "select k, count(*) as n, sum(v) as s from t group by k order by s desc, k asc limit 10 offset 5",
    "select distinct k from t order by k asc limit 10 offset 5",
    "select distinct v from t order by v asc limit 10 offset 5",
    "select id, v, rank() over (order by v asc) as r from t order by r asc, id asc limit 10 offset 5",
    "select id, v from (select id, v from t order by v asc, id asc limit 100 offset 5) sub order by v asc, id asc limit 10 offset 5",
    "select id, v from t union all select id, v from t order by v asc, id asc limit 10 offset 5",
    "select id, v from t order by v asc, id asc limit 10 offset 0",
    "select id, v from t order by v asc, id asc offset 5",
    "select id, v from t order by v asc, id asc fetch first 10 rows only offset 5 rows",
  )

  "sweep" should "agree with DuckDB under every config" in {
    queries.foreach(agree)
  }

end TestLimitOffsetSweep1529
