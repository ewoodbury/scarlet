package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Path}
import java.sql.DriverManager

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideInput}
import com.ewoodbury.scarlet.parquet.ParquetReader
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

final class TestLimitOffsetKinds2_1529 extends AnyFlatSpec with Matchers with SqlBatch with SqlQueryCheck:

  private val n = 3000
  private val t: Dataset[Row] = DatasetPlans.ofColumns(
    Vector(
      WideInput.ints("id", Array.tabulate(n)(identity)),
      WideInput.ints("v", Array.tabulate(n)(i => (i * 37) % 1009)),
    ),
    4,
  )
  private val tables: Map[String, Dataset[Row]] = Map("t" -> t)

  private def runWith(conf: EngineConfig, sql: String): List[Vector[Cell]] =
    EngineConfig.set(conf)
    try
      Sql.run(sql, tables) match
        case QueryResult.Rows(ds) => ds.collect().toList.map(_.cells)
        case QueryResult.Value(_, _) => fail(s"expected rows for $sql")
    finally EngineConfig.set(base)

  private val spillConf = base.copy(spillEnabled = true, spillBudgetBytes = 64L << 10)

  "scalar results with limit and offset" should "agree with DuckDB" in {
    val queries = Vector(
      "select count(*) from t order by 1 limit 1 offset 0",
      "select count(*) from t order by 1 limit 1 offset 1",
      "select count(*) from t order by 1 limit 0 offset 0",
      "select max(v) from t order by 1 limit 1 offset 0",
      "select max(v) from t order by 1 limit 1 offset 1",
      "select sum(v) from t limit 1 offset 0",
    )
    queries.foreach { sql =>
      val wanted = DuckConformance.query(sql, tables)
      sameRows(runWith(base, sql), wanted) shouldBe true
      sameRows(runWith(spillConf, sql), wanted) shouldBe true
    }
  }

  private def duckExecute(sql: String): Unit =
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      try statement.execute(sql)
      finally statement.close()
    finally connection.close()

  private val schema = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("b", ColumnKind.Binary),
    ColumnField("u", ColumnKind.Uuid),
    ColumnField("flag", ColumnKind.Bool),
  )

  private def rowsOf(conf: EngineConfig, path: Path, sql: String): List[Vector[Cell]] =
    EngineConfig.set(conf)
    try
      Sql.run(sql, Map("t" -> Dataset.fromSource(ParquetReader.source(path, schema)))) match
        case QueryResult.Rows(ds) => ds.collect().toList.map(_.cells)
        case other => fail(s"expected rows for $sql, found $other")
    finally EngineConfig.set(base)

  "binary, uuid and bool keys with limit and offset" should "keep limit and offset" in {
    val dir = Files.createTempDirectory("scarlet-kind1529")
    val path = dir.resolve("kinds.parquet")
    try
      duckExecute(
        s"""COPY (SELECT CAST(i AS INT) AS id, CAST('b' || (i % 997) AS BLOB) AS b, md5(CAST(i AS VARCHAR))::UUID AS u, (i % 2 = 0) AS flag FROM range(3000) t(i)) TO '${path.toString}' (FORMAT PARQUET)""",
      )
      val queries = Vector(
        "select id, b from t order by b asc, id asc limit 10 offset 5",
        "select id, b from t order by b desc, id asc limit 10 offset 5",
        "select id, u from t order by u asc, id asc limit 10 offset 5",
        "select id, u from t order by u desc, id asc limit 10 offset 5",
        "select id, flag from t order by flag asc, id asc limit 10 offset 5",
        "select id, flag from t order by flag desc, id asc limit 10 offset 5",
      )
      queries.foreach { sql =>
        rowsOf(base, path, sql) shouldBe rowsOf(spillConf, path, sql)
      }
    finally
      Files.deleteIfExists(path)
      Files.deleteIfExists(dir)
  }

end TestLimitOffsetKinds2_1529
