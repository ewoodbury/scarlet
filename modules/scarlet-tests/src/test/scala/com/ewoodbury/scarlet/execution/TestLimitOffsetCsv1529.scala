package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Path}

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.io.CsvReader
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

final class TestLimitOffsetCsv1529 extends AnyFlatSpec with Matchers with SqlBatch:

  private val schema = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("k", ColumnKind.Int32),
    ColumnField("v", ColumnKind.Int32),
  )

  private def writeCsv(rows: Int): Path =
    val dir = Files.createTempDirectory("scarlet-csv-1529")
    val path = dir.resolve("t.csv")
    val lines = (0 until rows).map(i => s"$i,${(i * 7919) % 997},${(i * 37) % 1009}")
    Files.writeString(path, ("id,k,v" +: lines).mkString("\n") + "\n")
    path

  private def rowsOf(conf: EngineConfig, path: Path, chunkRows: Int, sql: String): List[Vector[Cell]] =
    EngineConfig.set(conf)
    try
      Sql.run(sql, Map("t" -> Dataset.fromSource(CsvReader.source(path, schema, chunkRows = chunkRows)))) match
        case QueryResult.Rows(ds) => ds.collect().toList.map(_.cells)
        case other => fail(s"expected rows for $sql, found $other")
    finally EngineConfig.set(base)

  private val spillConf = base.copy(spillEnabled = true, spillBudgetBytes = 1L)

  "csv scan with sort and limit and offset" should "agree across configs" in {
    val path = writeCsv(5000)
    try
      val queries = Vector(
        "select id, v from t order by v asc, id asc limit 10 offset 500",
        "select id, v from t order by v desc, id asc limit 10 offset 500",
        "select v from t order by k asc, id asc limit 10 offset 500",
        "select id, v from t order by v asc, id asc limit 0 offset 500",
        "select id, v from t order by v asc, id asc limit 10 offset 6000",
        "select id, v from t order by v asc, id asc offset 500",
      )
      queries.foreach { sql =>
        rowsOf(base, path, 2, sql) shouldBe rowsOf(spillConf, path, 2, sql)
        rowsOf(base, path, 500, sql) shouldBe rowsOf(spillConf, path, 500, sql)
      }
    finally Files.deleteIfExists(path)
  }

end TestLimitOffsetCsv1529
