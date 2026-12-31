package com.ewoodbury.scarlet.parquet

import java.nio.file.Files
import java.sql.DriverManager

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.*

/** The footer of a written file as DuckDB shows it. Other readers are stricter than DuckDB. */
final class TestParquetWriterSchema extends AnyFunSuite with Matchers:

  test("a timestamp is written without a zone") {
    val field = ColumnField("at", ColumnKind.Timestamp)
    val path = Files.createTempFile("scarlet-timestamp", ".parquet")
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      ParquetWriter.write(
        Dataset.from(Seq(Row(Vector(field), Vector(Cell.Timestamp(1577836800000001L))))),
        path,
      )
      val statement = connection.createStatement()
      val rows = statement.executeQuery(
        "select logical_type, (select cast(\"at\" as varchar) from read_parquet('" + path + "'))" +
          " from parquet_schema('" + path + "') where name = 'at'",
      )
      rows.next() shouldBe true
      val logical = rows.getString(1)
      logical should include("isAdjustedToUTC=0")
      logical should include("MICROS")
      rows.getString(2) shouldBe "2020-01-01 00:00:00.000001"
      Dataset.fromSource(ParquetReader.source(path)).collect().toVector.flatMap(_.cells) shouldBe
        Vector(Cell.Timestamp(1577836800000001L))
    finally
      connection.close()
      Files.delete(path)
  }
