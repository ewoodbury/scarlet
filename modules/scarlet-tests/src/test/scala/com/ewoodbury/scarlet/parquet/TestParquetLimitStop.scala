package com.ewoodbury.scarlet.parquet

import java.io.RandomAccessFile
import java.nio.file.Files

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.parquet.internal.ParquetMeta
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * A pushed limit stops a Parquet scan before a later row group is decoded. The second group's page
 * is corrupt, so a full read fails and a one-row limit still returns the first row. The parallel
 * reader reserves each claimed group's rows against the limit, so a prefetched group past the
 * limit is never decoded; with one worker the sequential reader is lazy by construction.
 */
class TestParquetLimitStop extends AnyFlatSpec with Matchers:

  ExecutionModuleSupport.initialize()

  private def limitStopsBeforeCorrupt(): Unit =
    val schema = Vector(ColumnField("id", ColumnKind.Int32))
    val path = Files.createTempFile("scarlet-parquet-limit", ".parquet")
    try
      val ids = (0 until 20).toArray
      ParquetWriter.write(
        Dataset.fromColumns(Vector(Column.int32("id", ids))),
        path,
        10,
      )
      val file = new RandomAccessFile(path.toFile, "rw")
      try
        val meta = ParquetMeta.readFooter(file)
        val group = meta.rowGroups.lift(1).getOrElse(fail("expected a second row group"))
        val chunk = group.chunks.headOption.getOrElse(fail("expected a column chunk"))
        file.seek(chunk.dataPageOffset)
        file.write(0)
      finally file.close()
      val tables = Map("t" -> Dataset.fromSource(ParquetReader.source(path, schema)))
      Sql.run("select id from t limit 1", tables) match
        case QueryResult.Rows(rows) =>
          rows.collect().toList.map(_.cells) shouldBe List(Vector(Cell.Int32(0)))
        case QueryResult.Value(Some(value), _) => fail(s"expected rows, got $value")
        case QueryResult.Value(None, _) => fail("expected a scalar value")
      an[Exception] should be thrownBy {
        Sql.run(
          "select id from t",
          Map("t" -> Dataset.fromSource(ParquetReader.source(path, schema))),
        ) match
          case QueryResult.Rows(rows) => rows.collect()
          case QueryResult.Value(Some(value), _) => fail(s"expected rows, got $value")
          case QueryResult.Value(None, _) => fail("expected a scalar value")
      }
    finally Files.deleteIfExists(path)

  "a parquet limit" should "stop before a later corrupt row group" in {
    limitStopsBeforeCorrupt()
  }

  it should "stop before a later corrupt row group with one worker" in {
    EngineConfig.withOverride(EngineConfig.get.copy(threadPoolSize = 1)) {
      limitStopsBeforeCorrupt()
    }
  }
