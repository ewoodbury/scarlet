package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

final class TestLimitOffsetLarge1529 extends AnyFlatSpec with Matchers with SqlBatch:

  private val n = 100000
  private val ks = Array.tabulate(n)(i => (i * 7919) % 997)
  private val kPresent = Array.tabulate(n)(i => i % 13 != 0)
  private val vs = Array.tabulate(n)(i => (i * 37) % 1009)
  private val ds = Array.tabulate(n)(i => (i % 2003) * 0.25)
  private val ss = Array.tabulate(n)(i => "row" + (i % 500))
  private val sPresent = Array.tabulate(n)(i => i % 19 != 0)

  private val t: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array.tabulate(n)(identity)),
      WideInput.nullableInts("k", ks, kPresent),
      WideInput.ints("v", vs),
      WideInput.doubles("d", ds),
      WideInput.nullableStrings("s", ss, sPresent),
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
    "base" -> base,
    "spill-on" -> base.copy(spillEnabled = true, spillBudgetBytes = 1L),
    "batch64-threads4" -> base.copy(columnarBatchSize = 64, threadPoolSize = 4),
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

  "large in-memory input" should "keep limit and offset" in {
    agree("select id, v from t order by v asc, id asc limit 10 offset 50000")
    agree("select id, v from t order by v desc, id asc limit 10 offset 50000")
    agree("select v from t order by k asc, id asc limit 10 offset 50000")
    agree("select v from t order by k desc nulls first, id asc limit 10 offset 50000")
    agree("select id, s from t order by s asc, id asc limit 10 offset 50000")
    agree("select id, s from t order by s desc, id asc limit 10 offset 50000")
    agree("select id, s from t order by s asc nulls first, id asc limit 10 offset 50000")
    agree("select id, s from t order by s desc nulls first, id asc limit 10 offset 50000")
    agree("select id, s from t order by s asc, id asc limit 10 offset 50000")
    agree("select id, d from t order by d asc, id asc limit 10 offset 50000")
    agree("select id, v from t order by v asc, id asc limit 0 offset 50000")
    agree("select id, v from t order by v asc, id asc limit 10 offset 100000")
  }

end TestLimitOffsetLarge1529
