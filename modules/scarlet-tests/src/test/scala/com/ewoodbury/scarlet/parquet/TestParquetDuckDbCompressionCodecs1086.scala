package com.ewoodbury.scarlet.parquet

import java.nio.file.{Files, Path}
import java.sql.DriverManager

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1086: DuckDB-written files under each supported compression codec. Scarlet reads
 * UNCOMPRESSED, SNAPPY, GZIP and ZSTD cell for cell (nulls included) and scans, filters and
 * aggregates over the same files. LZ4 is refused by name, listing the codecs this reader reads.
 */
final class TestParquetDuckDbCompressionCodecs1086
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    val _ = Class.forName("org.duckdb.DuckDBDriver")

  private val schema = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("name", ColumnKind.Utf8),
    ColumnField("score", ColumnKind.Float64),
  )

  private val expected: Vector[Vector[Cell]] = (1 to 9).map { i =>
    Vector(
      Cell.Int32(i),
      if i % 3 == 0 then Cell.Null else Cell.Utf8(s"n$i"),
      Cell.Float64(i * 1.5),
    )
  }.toVector

  private def withDuckDb(codec: String)(body: Path => Unit): Unit =
    val path = Files.createTempFile("parquet1086", ".parquet")
    try
      val connection = DriverManager.getConnection("jdbc:duckdb:")
      try
        val statement = connection.createStatement()
        statement.execute(
          s"""COPY (
             |  SELECT CAST(i AS INT) AS id,
             |         CASE WHEN i % 3 = 0 THEN CAST(NULL AS VARCHAR) ELSE ('n' || CAST(i AS VARCHAR)) END AS name,
             |         CAST(i AS DOUBLE) * 1.5 AS score
             |  FROM generate_series(1, 9) t(i)
             |) TO '${path.toString}' (FORMAT PARQUET, COMPRESSION '$codec')""".stripMargin,
        )
        statement.close()
      finally connection.close()
      body(path)
    finally Files.deleteIfExists(path)

  private def cellsOf(path: Path): Vector[Vector[Cell]] =
    ParquetReader.read(path, schema).collect().map(_.cells).toVector

  "a DuckDB-written file" should "read cell for cell under every supported codec" in {
    withDuckDb("uncompressed")(path => cellsOf(path) shouldBe expected)
    withDuckDb("snappy")(path => cellsOf(path) shouldBe expected)
    withDuckDb("gzip")(path => cellsOf(path) shouldBe expected)
    withDuckDb("zstd")(path => cellsOf(path) shouldBe expected)
  }

  it should "scan, filter and aggregate over compressed files" in {
    withDuckDb("snappy") { path =>
      val input: Map[String, Dataset[com.ewoodbury.scarlet.core.Row]] =
        Map("t" -> Dataset.fromSource(ParquetReader.source(path, schema)))
      Sql.run("select id, score from t where id > 7 order by id", input) match
        case QueryResult.Rows(rows) =>
          rows.collect().map(_.cells).toList shouldBe List(
            Vector(Cell.Int32(8), Cell.Float64(12.0)),
            Vector(Cell.Int32(9), Cell.Float64(13.5)),
          )
        case other => fail(s"expected rows, got $other")
    }
    withDuckDb("zstd") { path =>
      val input: Map[String, Dataset[com.ewoodbury.scarlet.core.Row]] =
        Map("t" -> Dataset.fromSource(ParquetReader.source(path, schema)))
      Sql.run("select count(*) from t where name is not null", input) match
        case QueryResult.Value(Some(6L), _) => ()
        case other => fail(s"expected count 6, got $other")
    }
  }

  it should "refuse LZ4 by name" in {
    withDuckDb("lz4") { path =>
      val thrown = the[IllegalArgumentException] thrownBy cellsOf(path)
      thrown.getMessage should include("compression codec LZ4_RAW")
      thrown.getMessage should include("UNCOMPRESSED, SNAPPY, GZIP, and ZSTD")
    }
  }
