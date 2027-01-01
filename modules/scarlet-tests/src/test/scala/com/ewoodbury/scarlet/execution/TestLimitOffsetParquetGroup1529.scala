package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Path}
import java.sql.DriverManager

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.parquet.ParquetReader
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

final class TestLimitOffsetParquetGroup1529 extends AnyFlatSpec with Matchers with SqlBatch:

  private val schema = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("k", ColumnKind.Int32),
    ColumnField("v", ColumnKind.Int32),
  )

  private def duckExecute(sql: String): Unit =
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      try statement.execute(sql)
      finally statement.close()
    finally connection.close()

  private def withFile(rows: Int, rowGroupSize: Int)(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-parquet-1529-group")
    val path = dir.resolve("data.parquet")
    try
      duckExecute(
        s"COPY (SELECT CAST(i AS INT) AS id, CAST((i * 7919) % 997 AS INT) AS k, CAST((i * 37) % 1009 AS INT) AS v FROM range($rows) t(i)) TO '${path.toString}' (FORMAT PARQUET, ROW_GROUP_SIZE $rowGroupSize)",
      )
      body(path)
    finally
      Files.deleteIfExists(path)
      Files.deleteIfExists(dir)

  private def rowsOf(path: Path, sql: String): List[Vector[Cell]] =
    Sql.run(sql, Map("t" -> Dataset.fromSource(ParquetReader.source(path, schema)))) match
      case QueryResult.Rows(ds) => ds.collect().toList.map(_.cells)
      case other => fail(s"expected rows for $sql, found $other")

  private def rowsOfConf(conf: EngineConfig, path: Path, sql: String): List[Vector[Cell]] =
    EngineConfig.set(conf)
    try rowsOf(path, sql)
    finally EngineConfig.set(base)

  private val spillConf = base.copy(spillEnabled = true, spillBudgetBytes = 1L, columnarBatchSize = 4)

  "group by with ordinal and aggregate sort keys, spill on" should "keep limit and offset" in {
    withFile(2500, 1000) { path =>
      val queries = Vector(
        "select k, count(*) as n, sum(v) as s from t group by k order by 3 desc, 1 asc limit 5 offset 2",
        "select k, count(*) as n, sum(v) as s from t group by k order by s desc, k asc limit 5 offset 2",
        "select k, count(*) as n from t group by k order by n desc, k asc limit 5 offset 2",
        "select k, count(*) as n from t group by k order by 2 desc, 1 asc limit 5 offset 2",
        "select k, sum(v) as s from t group by k having sum(v) > 1000 order by s desc, k asc limit 5 offset 2",
        "select id, v from t order by v asc, id asc limit 100 offset 999",
        "select k from t order by k asc, id asc limit 100 offset 999",
      )
      queries.foreach { sql =>
        rowsOfConf(base, path, sql) shouldBe rowsOfConf(spillConf, path, sql)
      }
    }
  }

end TestLimitOffsetParquetGroup1529
