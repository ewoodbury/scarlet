package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

final class TestLimitOffsetFoldTop1529 extends AnyFlatSpec with Matchers with SqlBatch with SqlQueryCheck:

  // Above FoldRows (32768), so the fused int-pair top fold can engage.
  private val n = 50000
  private val t: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("k", Array.tabulate(n)(i => (i * 7919) % 997)),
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

  private val configs: Vector[(String, EngineConfig)] = Vector(
    "base" -> base,
    "spill-on" -> base.copy(spillEnabled = true, spillBudgetBytes = 64L << 10),
    "batch64-threads4" -> base.copy(columnarBatchSize = 64, threadPoolSize = 4),
    "batch64-threads4-spill-on" -> base.copy(
      columnarBatchSize = 64,
      threadPoolSize = 4,
      spillEnabled = true,
      spillBudgetBytes = 64L << 10,
    ),
  )

  private def agree(sql: String): Unit =
    val wanted = DuckConformance.query(sql, tables)
    configs.foreach { case (name, conf) =>
      withClue(s"$sql under $name: ") {
        sameRows(runWith(conf, sql), wanted) shouldBe true
      }
    }

  "int-pair top fold with offset" should "keep the top n + m and drop the first m" in {
    agree("select k, v from t order by v desc, k asc limit 10 offset 5")
    agree("select k, v from t order by v desc, k asc limit 10 offset 0")
    agree("select k, v from t order by v desc, k asc limit 1 offset 1")
    agree("select k, v from t order by v desc, k asc limit 10 offset 49990")
    agree("select k, v from t order by v desc, k asc limit 10 offset 50000")
    agree("select k, v from t order by v desc, k asc limit 0 offset 5")
    agree("select v, k from t order by v desc, k asc limit 10 offset 5")
    agree("select k, v from t where v > 500 order by v desc, k asc limit 10 offset 5")
    agree("select k, v from t where k > 10 order by v desc, k asc limit 10 offset 5")
  }

  "below the fold threshold" should "agree with DuckDB" in {
    val small: Dataset[Row] = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array.tabulate(100)(i => (i * 7919) % 997)),
        WideInput.ints("v", Array.tabulate(100)(i => (i * 37) % 1009)),
      ),
      2,
    )
    val smallTables = Map("t" -> small)
    val queries = Vector(
      "select k, v from t order by v desc, k asc limit 10 offset 5",
      "select k, v from t order by v desc, k asc limit 10 offset 100",
      "select k, v from t order by v desc, k asc limit 0 offset 5",
    )
    queries.foreach { sql =>
      val wanted = DuckConformance.query(sql, smallTables)
      Vector(base, base.copy(spillEnabled = true, spillBudgetBytes = 64L << 10)).foreach { conf =>
        EngineConfig.set(conf)
        try
          Sql.run(sql, smallTables) match
            case QueryResult.Rows(ds) =>
              sameRows(ds.collect().toList.map(_.cells), wanted) shouldBe true
            case other => fail(s"expected rows for $sql, found $other")
        finally EngineConfig.set(base)
      }
    }
  }

end TestLimitOffsetFoldTop1529
