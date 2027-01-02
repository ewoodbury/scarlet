package com.ewoodbury.scarlet.execution

import java.nio.file.Files

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.parquet.{ParquetReader, ParquetWriter}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1650: `collectMeasured`'s `columnarPath` must report the plan that actually ran.
 * Lowering the unbound plan failed for a schema-free Parquet source (no schema yet), so queries
 * `explain` called columnar reported row. Lowering the bound plan fixes that; this test pins
 * agreement between `explain`, `publishedBatches`, and `columnarPath`.
 */
class TestColumnarPathMetric1650 extends AnyFunSuite with Matchers:

  test("a schema-free Parquet query explain calls columnar reports columnarPath true") {
    val path = Files.createTempFile("scarlet-columnar-path-metric-1650", ".parquet")
    try
      ParquetWriter.write(
        Dataset.fromColumns(Vector(Column.int32("id", Array(1, 2, 3, 4, 5)))),
        path,
      )
      val tables: Map[String, Dataset[com.ewoodbury.scarlet.core.Row]] =
        Map("t" -> Dataset.fromSource(ParquetReader.source(path)))
      val sql = "select id from t where id > 2"
      Sql.explain(sql, tables) should include("path: columnar")
      val measured =
        Sql.run(sql, tables) match
          case QueryResult.Rows(ds) => ds.collectMeasured()
          case _ => fail("expected Rows")
      measured.result.toSeq.size shouldBe 3
      measured.metrics.columnarPath shouldBe true
      measured.metrics.publishedBatches should be > 0L
      val counted =
        Sql.run(sql, tables) match
          case QueryResult.Rows(ds) => ds.countMeasured()
          case _ => fail("expected Rows")
      counted.result shouldBe 3L
      counted.metrics.columnarPath shouldBe true
      counted.metrics.publishedBatches should be > 0L
    finally Files.deleteIfExists(path)
  }
